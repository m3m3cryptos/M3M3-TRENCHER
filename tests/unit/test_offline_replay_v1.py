from __future__ import annotations

from contextlib import closing, nullcontext
from dataclasses import replace
from functools import partial
from hashlib import sha256
from http.server import BaseHTTPRequestHandler
from io import BytesIO
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
from threading import Event
import time
from types import SimpleNamespace
from unittest.mock import Mock
from urllib.parse import parse_qs, urlsplit
from urllib.request import url2pathname

import psutil
import pytest

from m3m3.campaign import offline_replay_v1
from m3m3.campaign import candidate_register_v1 as candidate_journal
from m3m3.campaign import campaign_evidence_proof_v1 as evidence_proof
from m3m3.campaign import durable_decision_intake_bridge_v1 as intake
from m3m3.campaign import evidence_provenance_comparison_v1 as evidence_comparison
from m3m3.campaign import live_feature_evidence_acquisition_v1 as acquisition
from m3m3.campaign import prospective_calibration_campaign_v1 as campaign
from m3m3.campaign import prospective_evidence_capture_v1 as capture
from m3m3.campaign import shadow_decision_runtime_v1 as runtime
from m3m3.campaign.live_feature_evidence_acquisition_v1 import LiveFeatureEvidenceAcquirerV1
from m3m3.campaign.campaign_evidence_proof_v1 import campaign_evidence_proof_v1
from m3m3.campaign.prospective_calibration_campaign_v1 import (
    CampaignPolicyV1, _JsonRiskContextProviderV1, _transition, create_campaign_v1,
)
from m3m3.decision.adapters.common_v1 import SignalEvaluationIdentityV1, canonical_source_digest
from m3m3.decision.evidence_provenance_contract_v1 import EVIDENCE_PROVENANCE_VERSION_V1, EvidenceStreamV1
from m3m3.decision.materializers.codecs_v1 import (
    decode_signal_source_payload_v1, encode_signal_source_payload_v1,
)
from m3m3.decision.materializers.holder_materializer_v1 import materialize_holder_v1
from m3m3.decision.materializers.signal_materialization_v1 import (
    SignalMaterializationRepositoriesV1, materialize_and_fuse_v1,
)
from m3m3.decision.outcome_observation_contract_v1 import WATCH_SOURCE_V1
from m3m3.decision.signal_contract_v1 import canonical_digest, canonical_json, canonical_utc
from m3m3.events.feature_evidence_v1 import CACHE_OBSERVATION_REUSED, LEGACY_HISTORY_REFERENCE
from m3m3.ingestion.gmgn.client import GMGNResponse
from m3m3.ingestion.gmgn.evidence_provider_v1 import GMGNComponentEvidenceV1, GMGNEvidenceProviderV1
from m3m3.ingestion.solana.token_evidence_v1 import SolanaTokenEvidenceClientV1
from m3m3.market_watch.admitted_v1 import FIXTURE_PROVIDER, AdmittedTokenWatchPolicyV1
from m3m3.providers import ProviderRateLimited, RetryPolicy
from m3m3.storage.fused_v1 import append_fused_snapshot, open_fused_v1
from m3m3.storage.evidence_provenance_comparison_v1 import COMPARISON_ENV, open_comparison_journal_v1
from m3m3.storage.evidence_provenance_v1 import FEATURE_STREAM, MARKET_STREAM, EvidenceJournalV1
from m3m3.storage.schema import ensure_intelligence_schema
from m3m3.storage.signal_source_history_v1 import SignalSourceHistoryReaderV1, SignalSourceHistoryStoreV1
from tests.unit.test_prospective_evidence_capture_v1 import _at

from test_durable_decision_intake_bridge_v1 import TOKEN as FUSED_TOKEN, _snapshot as fused_snapshot
from test_discard_sample_v1 import selected_token
from test_admission_bridge_v1 import TOKENS as MARKET_TOKENS, at as market_time, market_snapshot, starter
from test_gmgn_optional_evidence_v1 import INFO, SECURITY, PrimaryRpc, _fake_gmgn
from test_live_feature_evidence_acquisition_v1 import MetadataRpcOpener
from test_shadow_decision_runtime_v1 import (
    HEAD, T1, T2, T3, TOKEN_A, TOKEN_B, _close_runtime_frontier, _config, _populate, _strict_runtime, _trigger,
)


def _closed_campaign(tmp_path, *, close=True):
    policy = CampaignPolicyV1(duration_seconds=3600, checkpoint_interval_seconds=300)
    paths = create_campaign_v1("campaign-1", policy, repository_root=tmp_path, code_head=HEAD, created_at_utc=T1)
    intake = paths.intake_root("solana")
    intake.mkdir(parents=True, exist_ok=True)
    (intake / "risk-contexts.json").write_text("{}", encoding="utf-8")
    with SignalSourceHistoryStoreV1(intake / "source-history.sqlite3") as history:
        _populate(history, TOKEN_A)
        _populate(history, TOKEN_B)
        triggers = (
            _trigger(TOKEN_A, order=1, at=T1, identity="a-1"),
            _trigger(TOKEN_B, order=1, at=T1, identity="b-1"),
            _trigger(TOKEN_A, order=2, at=T2, identity="a-2"),
        )
        with _strict_runtime(paths.runtime_root("solana"), history) as runtime:
            for trigger in triggers:
                runtime.admit(trigger)
            _close_runtime_frontier(runtime, triggers)
            for _ in range(4):
                if runtime.process_cycle(now_utc=T3)["pending"] == 0:
                    break
    if close:
        _transition(paths, "CLOSED")
    return paths


def _factory(history_db, _risk_contexts):
    return _config(SignalSourceHistoryReaderV1(history_db))


@pytest.mark.parametrize("start,finish", [(True, True), (False, True), (True, False)])
def test_uncertified_replay_records_cleanliness_without_changing_match(tmp_path, monkeypatch, start, finish):
    paths = _closed_campaign(tmp_path / "repo")
    checks = iter((start, finish))
    monkeypatch.setattr(offline_replay_v1, "executing_tree_clean_v1", lambda: next(checks))
    report = offline_replay_v1.offline_replay_campaign_v1(
        paths, work_dir=tmp_path / "work", chains=("solana",), config_factory=_factory, executed_code_head=HEAD,
    )
    assert report["status"] == "MATCH" and report["executed_tree_clean"] is (start and finish)
    assert campaign._read_json(tmp_path / "work/offline-replay.json") == report
    assert not (paths.readiness_root / "offline-replay.json").exists()


def test_offline_replay_matches_and_leaves_sources_untouched(tmp_path):
    paths = _closed_campaign(tmp_path / "repo")
    report = offline_replay_v1.offline_replay_campaign_v1(
        paths, work_dir=tmp_path / "work", chains=("solana",), config_factory=_factory, executed_code_head=HEAD,
    )
    assert report["status"] == "MATCH" and report["sources_unchanged"] is True
    chain = report["chains"]["solana"]
    assert chain["status"] == "MATCH" and chain["expected_count"] == chain["actual_count"] == 3
    written = json.loads((tmp_path / "work/offline-replay.json").read_text(encoding="utf-8"))
    assert written["status"] == "MATCH"


def _acquisition_manager(paths, clock, monkeypatch, rpc_factory=PrimaryRpc, *, watch_provider=None):
    monkeypatch.setattr(campaign, "utc_now", lambda: clock[0])
    for module in (campaign, intake, capture, runtime):
        monkeypatch.setattr(module, "_repo_root", lambda: paths.repository_root)
    monkeypatch.setattr(campaign, "LiveFeatureEvidenceAcquirerV1",
                        partial(LiveFeatureEvidenceAcquirerV1, clock=lambda: clock[0]))
    monkeypatch.setattr(campaign, "SolanaTokenEvidenceClientV1", lambda **_: rpc_factory())
    manager = campaign.ProspectiveCalibrationCampaignV1(paths, watch_provider=watch_provider)
    open_capture = manager._open_capture_worker
    monkeypatch.setattr(manager, "_open_capture_worker",
                        lambda chain, **_: open_capture(chain, periodic=False, timeout_seconds=10))
    return manager


@pytest.mark.parametrize("scheme", ["http", "https"])
@pytest.mark.parametrize("truncation", ["chunk", "status-line"])
def test_truncated_rpc_campaign_replay(tmp_path, monkeypatch, scheme, truncation, loopback_http_server):
    calls = []

    class IncompleteRPC(BaseHTTPRequestHandler):
        def do_POST(self):
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            calls.append(request["method"])
            if truncation == "status-line":
                self.wfile.write(b"HTTP/1.")
                return
            body = json.dumps({"jsonrpc": "2.0", "id": request["id"], "result": None}).encode()
            self.send_response_only(200)
            self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()
            self.wfile.write(f"{len(body) + 10:x}\r\n".encode() + body)

    clock = [_at(60)]
    policy = CampaignPolicyV1(duration_seconds=3600, gmgn_mode="disabled", minimum_free_disk_bytes=0)
    paths = create_campaign_v1("eof", policy, repository_root=tmp_path, code_head=HEAD,
                               created_at_utc=_at(0))
    paths.market_root.mkdir(parents=True)
    with closing(open_fused_v1(paths.market_db)) as fused, fused:
        append_fused_snapshot(fused, fused_snapshot(_at(0)))
    sqlite3.connect(tmp_path / "data/trenches.db").close()
    with loopback_http_server(scheme, IncompleteRPC) as server:
        endpoint = f"{scheme}://127.0.0.1:{server.server_port}"
        manager = _acquisition_manager(paths, clock, monkeypatch, lambda: SolanaTokenEvidenceClientV1(endpoint))
        for name in ("_start_market", "_wait_market_store", "_stop_market", "_request_close"):
            monkeypatch.setattr(manager, name, lambda *args: None)

        def stop_after_cycle(_started):
            assert campaign._read_json(paths.lifecycle)["state"] == "RUNNING"
            rows = [row for row in manager.evidence_store.snapshots()
                    if row.provider == "solana_rpc" and row.availability != "PENDING"]
            assert {row.component_name for row in rows} == {"security", "developer", "holder"}
            for row in rows:
                assert row.availability == "DEGRADED"
                assert "PROVIDER_UNAVAILABLE" in row.reason_codes
                assert row.quality == 0 and not row.normalized_feature_values
            rpc_health, = manager.evidence_store.summary_light()["providers"]
            assert rpc_health["health"]["failure_kinds"] == {"UNAVAILABLE": 6}
            assert rpc_health["health"]["successes"] == 0
            assert manager.evidence_store.replay()["status"] == "MATCH"
            campaign._atomic_json(paths.stop_request, {"requested_at_utc": clock[0]})

        def close_fixture(_reasons):
            manager._close_pipeline(clean=True)
            return campaign._read_json(paths.checkpoint_latest)

        monkeypatch.setattr(manager, "_wait_for_pipeline_cycle", stop_after_cycle)
        monkeypatch.setattr(manager, "_run_finalization", close_fixture)
        assert manager.run() == 0

    assert set(calls) == {"getAccountInfo", "getTokenSupply"}
    report = offline_replay_v1.offline_replay_campaign_v1(
        paths, work_dir=tmp_path / "replay", executed_code_head=HEAD,
    )
    assert report["status"] == "MATCH" and report["sources_unchanged"] is True, report
    solana = report["chains"]["solana"]
    assert solana["expected_count"] == solana["actual_count"] > 0
    with SignalSourceHistoryReaderV1(tmp_path / "replay/solana/inputs/source-history.sqlite3") as history:
        for component in ("security", "developer"):
            assert history.latest_at_or_before(
                component=component, chain="solana", network="mainnet",
                token_address=FUSED_TOKEN, evaluated_at_utc=clock[0],
            ) is None
        market_holder = history.latest_at_or_before(
            component="holder", chain="solana", network="mainnet",
            token_address=FUSED_TOKEN, evaluated_at_utc=clock[0],
        )
        assert market_holder.payload["data"] == {"holder_count": 100}


def test_malformed_rpc_refresh_keeps_original_evidence_time_and_replays(tmp_path, monkeypatch):
    origin = 60
    clock = [_at(origin)]
    age = [0]

    def monotonic():
        return time.monotonic() + age[0]

    monkeypatch.setattr(acquisition, "time", SimpleNamespace(monotonic=monotonic))
    valid_rpc = MetadataRpcOpener()

    def open_rpc(request, timeout):
        if age[0] == 0:
            return valid_rpc(request, timeout)
        return nullcontext(BytesIO(b'{"jsonrpc":"2.0","result":'))

    policy = CampaignPolicyV1(duration_seconds=7200, gmgn_mode="disabled", minimum_free_disk_bytes=0)
    paths = create_campaign_v1("stale-rpc", policy, repository_root=tmp_path, code_head=HEAD,
                               created_at_utc=_at(0))
    paths.market_root.mkdir(parents=True)
    sqlite3.connect(tmp_path / "data/trenches.db").close()
    manager = _acquisition_manager(paths, clock, monkeypatch, lambda: SolanaTokenEvidenceClientV1(
        "https://rpc.invalid", opener=open_rpc, monotonic_clock=monotonic, wall_clock=lambda: clock[0],
        retry_policy=RetryPolicy(max_attempts=1),
    ))

    def append_market(price):
        with closing(open_fused_v1(paths.market_db)) as fused, fused:
            append_fused_snapshot(fused, fused_snapshot(clock[0], price=price))

    def evidence_at_cycle():
        return {row.component_name: row for row in manager.evidence_store.snapshots()
                if row.provider == "solana_rpc" and row.evaluated_at_utc == clock[0]}

    def security_status(seconds=None):
        evaluated_at = clock[0] if seconds is None else _at(origin + seconds)
        result = materialize_and_fuse_v1(
            identity=SignalEvaluationIdentityV1("solana", "mainnet", FUSED_TOKEN),
            evaluated_at_utc=evaluated_at, evaluation_id=f"at-{evaluated_at}",
            repositories=SignalMaterializationRepositoriesV1(history=manager.source_store),
        )
        return result.materialization.outcomes["security"].status

    clean = False
    try:
        append_market(2.0)
        manager._open_pipeline()
        original = evidence_at_cycle()
        assert original["security"].availability == original["holder"].availability == "AVAILABLE"
        assert original["developer"].availability == "PARTIAL"
        assert security_status() == "CONNECTED"

        age[0], clock[0] = 330, _at(origin + 330)
        append_market(2.1)
        manager._pipeline_cycle()
        refreshed = evidence_at_cycle()
        for component in ("security", "holder"):
            stale = refreshed[component]
            assert stale.availability == "DEGRADED" and stale.quality == 0
            assert {"PROVIDER_UNAVAILABLE", "STALE_BUT_VALID_CACHE"} <= set(stale.reason_codes)
            assert stale.observed_at_utc == original[component].observed_at_utc == _at(origin)
            assert stale.source_cutoff_utc == _at(origin)
            assert stale.normalized_feature_values["evidence_freshness"] == "STALE"
            record = manager.source_store.latest_at_or_before(
                component=component, chain="solana", network="mainnet",
                token_address=FUSED_TOKEN, evaluated_at_utc=clock[0],
            )
            assert record.source_identity == original[component].snapshot_id
        assert refreshed["developer"].observed_at_utc == _at(origin)  # Fresh cache hit.
        assert CACHE_OBSERVATION_REUSED in refreshed["developer"].reason_codes
        record = manager.source_store.latest_at_or_before(
            component="developer", chain="solana", network="mainnet",
            token_address=FUSED_TOKEN, evaluated_at_utc=clock[0],
        )
        assert record.source_identity == original["developer"].snapshot_id
        assert security_status() == "CONNECTED"

        age[0], clock[0] = 3650, _at(origin + 3650)
        append_market(2.2)
        manager._pipeline_cycle()
        expired = evidence_at_cycle()
        for component in ("security", "holder"):
            assert expired[component].reason_codes == ("PROVIDER_UNAVAILABLE",)
            assert not expired[component].normalized_feature_values
        assert security_status(3600) == "CONNECTED"
        assert security_status(3601) == security_status() == "STALE"
        assert manager.evidence_store.replay()["status"] == "MATCH"
        assert manager._drain_checkpoint(max_cycles=2, timeout_seconds=10)["identity"]["status"] == "MATCH"
        assert manager._checkpoint(full_audit=True)["identity_audit"]["status"] == "MATCH"
        clean = True
    finally:
        manager._close_pipeline(clean=clean)
    _transition(paths, "CLOSED")

    report = offline_replay_v1.offline_replay_campaign_v1(
        paths, work_dir=tmp_path / "replay", executed_code_head=HEAD,
    )
    assert report["status"] == "MATCH" and report["sources_unchanged"], report
    solana = report["chains"]["solana"]
    assert solana["expected_count"] == solana["actual_count"] >= 3
    print(f"Original observation retained at +330s, security STALE at +3650s, "
          f"checkpoint and replay MATCH ({solana['actual_count']} Solana ledger rows)")


def test_rpc_first_use_history_is_visible_to_legacy_checkpoint_and_replay(tmp_path, monkeypatch):
    monkeypatch.setenv(COMPARISON_ENV, "1")
    origin = 60
    clock, age = [_at(origin)], [0]
    valid = MetadataRpcOpener()

    def opener(request, timeout):
        with valid(request, timeout) as response:
            data = json.loads(response.read(2 * 1024 * 1024))
        data["result"]["context"] = {"slot": 1000 + age[0]}
        request_data = json.loads(request.data)
        if age[0] >= 360 and request_data["params"][1].get("encoding") == "jsonParsed":
            data["result"]["value"]["data"]["parsed"]["info"]["mintAuthority"] = FUSED_TOKEN
        return BytesIO(json.dumps(data).encode())

    def monotonic():
        return float(age[0])

    monkeypatch.setattr(acquisition, "time", SimpleNamespace(monotonic=monotonic))
    rpc = SolanaTokenEvidenceClientV1(opener=opener, monotonic_clock=monotonic, wall_clock=lambda: clock[0])
    other = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
    rpc.acquire_holder(other)
    policy = CampaignPolicyV1(duration_seconds=7200, gmgn_mode="disabled", minimum_free_disk_bytes=0)
    paths = create_campaign_v1("first-use-rpc", policy, repository_root=tmp_path, code_head=HEAD, created_at_utc=_at(0))
    paths.market_root.mkdir(parents=True)
    sqlite3.connect(tmp_path / "data/trenches.db").close()
    manager = _acquisition_manager(paths, clock, monkeypatch, lambda: rpc)

    def market_at(seconds, price):
        age[0], clock[0] = seconds, _at(origin + seconds)
        with closing(open_fused_v1(paths.market_db)) as fused, fused:
            append_fused_snapshot(fused, fused_snapshot(clock[0], price=price))

    try:
        market_at(0, 2.0)
        manager._open_pipeline()
        market_at(45, 2.1)
        manager._pipeline_cycle()
        age[0], clock[0] = 360, _at(origin + 360)
        rpc.acquire_security(FUSED_TOKEN)
        market_at(420, 2.2)
        manager._pipeline_cycle()
        drain = manager._drain_checkpoint(max_cycles=2, timeout_seconds=10)
        checkpoint = manager._checkpoint(full_audit=True)["identity_audit"]
        with closing(sqlite3.connect(manager.source_store.path)) as db:
            records = db.execute(
                "SELECT component,observed_at_utc,persisted_at_utc FROM signal_source_history_v1 "
                "WHERE component IN ('holder','security') ORDER BY rowid",
            ).fetchall()
        with closing(sqlite3.connect(paths.runtime_root("solana") / "ledger/shadow-decisions.sqlite3")) as db:
            decisions = db.execute(
                "SELECT evaluated_at_utc,analytical_decision,risk_decision FROM shadow_decision_ledger_v1 ORDER BY sequence",
            ).fetchall()
        with closing(sqlite3.connect(paths.intake_root("solana") / "bridge-state.sqlite3")) as db:
            durable_orders = db.execute(
                "SELECT evaluated_at_utc,durable_order,trigger_id FROM decision_intake_trigger_v1 "
                "ORDER BY evaluated_at_utc,durable_order,trigger_id",
            ).fetchall()
        # Captured on 33962c2 with the same schedule and RPC responses.
        expected = [
            (0, 190781693610748683, "0472ba9ca2"), (0, 217006125660768781, "3fc1d85789"),
            (0, 219126177655601230, "58c8ac3137"), (0, 288307108886136886, "bd945538d3"),
            (0, 1089772723407635347, "676f7b9071"), (45, 558616733533576221, "f00dee49fb"),
            (45, 572108472646924847, "366a94f4ba"), (45, 1096643301367325184, "b7dda9e19f"),
            (420, 648870908924973607, "2a8e89673c"),
            (420, 1042239483464014463, "f73dab8a8d"), (420, 1052987771266632801, "b9e23a57d1"),
        ]
        baseline = {prefix for _, _, prefix in expected}
        kept = [(at, order, key[:10]) for at, order, key in durable_orders if key[:10] in baseline]
        added = [(at, key) for at, _, key in durable_orders if key[:10] not in baseline]
        assert kept == [(_at(origin + seconds), order, prefix) for seconds, order, prefix in expected]
        assert sorted(at for at, _ in added) == [_at(origin + 45), _at(origin + 420)]
        print(f"RPC first-use fixture decisions={decisions} acquisition_history={records}")
        assert drain["identity"]["status"] == checkpoint["status"] == "MATCH"
        assert len(decisions) == 13 and {(analytical, risk) for _, analytical, risk in decisions} == {("WATCH", "DEFER")}
        assert records == [
            ("security", _at(origin), _at(origin)),
            ("holder", _at(origin), _at(origin + 45)),
            ("holder", _at(origin), _at(origin + 420)),
        ]
        with open_comparison_journal_v1(manager.evidence_store.path, FEATURE_STREAM, readonly=True) as proof:
            metadata, = [row.payload()["sample"] for row in proof.page(0, proof.head().sequence)
                         if row.kind == "history"
                         and row.payload()["sample"]["source"]["fact"] == "metadata_account"]
            assert metadata["commitment"] == "confirmed" and metadata["position"] == 1000
    finally:
        manager._close_pipeline(clean=True)
    _transition(paths, "CLOSED")
    replay = offline_replay_v1.offline_replay_campaign_v1(paths, work_dir=tmp_path / "replay", executed_code_head=HEAD)
    solana = replay["chains"]["solana"]
    assert replay["status"] == "MATCH" and replay["sources_unchanged"]
    assert solana["expected_count"] == solana["actual_count"] == len(decisions)


@pytest.mark.parametrize("enabled", [False, True])
def test_pipeline_with_concurrent_comparison_writer(tmp_path, monkeypatch, caplog, enabled):
    if enabled:
        monkeypatch.setenv(COMPARISON_ENV, "1")
    else:
        monkeypatch.delenv(COMPARISON_ENV, raising=False)
    clock = [_at(60)]
    rpc = SolanaTokenEvidenceClientV1(opener=MetadataRpcOpener(), wall_clock=lambda: clock[0])
    paths = create_campaign_v1(
        "rpc-cycle", CampaignPolicyV1(duration_seconds=7200, gmgn_mode="disabled", minimum_free_disk_bytes=0),
        repository_root=tmp_path, code_head=HEAD, created_at_utc=_at(0),
    )
    paths.market_root.mkdir(parents=True)
    sqlite3.connect(tmp_path / "data/trenches.db").close()
    manager = _acquisition_manager(paths, clock, monkeypatch, lambda: rpc)
    feature_path = paths.feature_root / "feature-evidence.sqlite3"
    feature_path.parent.mkdir(parents=True)
    try:
        with open_comparison_journal_v1(feature_path, FEATURE_STREAM) as journal, journal.transaction():
            with closing(open_fused_v1(paths.market_db)):
                pass
            manager._open_pipeline()
            clock[0] = _at(75)
            with closing(open_fused_v1(paths.market_db)) as fused, fused:
                append_fused_snapshot(fused, fused_snapshot(clock[0], price=2.0))
            assert manager._pipeline_cycle()["acquired"] > 0
            security, = (row for row in manager.evidence_store.snapshots()
                         if row.component_name == "security" and row.availability == "AVAILABLE")
            assert journal.head().sequence == 0
        report = paths.root / "reports/provenance-comparison.json"
        if enabled:
            assert json.loads(report.read_bytes())["feature_scan"] == {
                "status": "ERROR", "code": "COMPARISON_JOURNAL_BUSY",
            }
            assert "operation=rpc_final code=COMPARISON_JOURNAL_BUSY" in caplog.text
            manager._record_provenance_comparison()
            with open_comparison_journal_v1(feature_path, FEATURE_STREAM, readonly=True) as journal:
                assert journal.entry("issue", security.snapshot_id).payload()["code"] == "FEATURE_LINEAGE_UNAVAILABLE"
        else:
            assert not report.exists()
            assert "evidence_provenance_comparison" not in caplog.text
    finally:
        manager._close_pipeline(clean=True)


@pytest.mark.parametrize(("mode", "seconds", "call_count", "failure"), [
    ("fresh-cache", 60, 2, None),
    ("failed-refresh", 330, 4, "UNAVAILABLE"),
    ("429", 330, 3, "RATE_LIMITED"),
    ("rolling-budget", 330, 4, None),
])
def test_gmgn_cache_keeps_original_observation_and_replays(
    tmp_path, monkeypatch, mode, seconds, call_count, failure,
):
    origin = 60
    clock = [_at(origin)]
    age = [0]
    calls = []

    def monotonic():
        return age[0]

    class Client:
        def run(self, args, **_):
            calls.append(args[1])
            if age[0] and failure:
                error = "HTTP 429 rate limit" if mode == "429" else "service unavailable"
                return GMGNResponse({}, "", error, 1)
            address = args[args.index("--address") + 1]
            data = dict(INFO if args[1] == "info" else SECURITY, address=address)
            if args[1] == "info":
                data["dev"] = {**data["dev"], "fund_from_ts": _at(origin - 1)}
            return GMGNResponse(data, "", "", 0)

    gmgn = GMGNEvidenceProviderV1(
        client=Client(), enabled=True, min_interval_seconds=0,
        max_requests_per_minute=2 if mode == "rolling-budget" else 6,
        monotonic_clock=monotonic, wall_clock=lambda: clock[0],
    )
    monkeypatch.setenv("GMGN_API_KEY", "fixture")
    monkeypatch.setattr(campaign, "GMGNEvidenceProviderV1", lambda **_: gmgn)
    monkeypatch.setattr(acquisition, "time", SimpleNamespace(monotonic=monotonic))
    paths = create_campaign_v1(
        mode, CampaignPolicyV1(duration_seconds=7200, gmgn_mode="enabled", minimum_free_disk_bytes=0),
        repository_root=tmp_path, code_head=HEAD, created_at_utc=_at(0),
    )
    paths.market_root.mkdir(parents=True)
    sqlite3.connect(tmp_path / "data/trenches.db").close()
    manager = _acquisition_manager(paths, clock, monkeypatch)

    def append_market(price):
        with closing(open_fused_v1(paths.market_db)) as fused, fused:
            append_fused_snapshot(fused, fused_snapshot(clock[0], price=price))

    def evidence_at_cycle():
        return {row.component_name: row for row in manager.evidence_store.snapshots()
                if row.provider == "gmgn" and row.evaluated_at_utc == clock[0]}

    def holder_at(seconds):
        return materialize_holder_v1(
            manager.source_store, identity=SignalEvaluationIdentityV1("solana", "mainnet", FUSED_TOKEN),
            evaluated_at_utc=_at(origin + seconds),
        ).status

    clean = False
    try:
        append_market(2.0)
        manager._open_pipeline()
        original = evidence_at_cycle()
        assert calls == ["info", "security"]
        assert holder_at(0) == "CONNECTED"
        names = ("holder", "wallet", "lineage")
        assert all(original[name].availability == "PARTIAL" for name in names)

        age[0], clock[0] = seconds, _at(origin + seconds)
        if mode == "rolling-budget":
            gmgn.acquire(chain="solana", address="other-token", evaluated_at_utc=clock[0],
                         deadline_monotonic=monotonic() + 2)
        append_market(2.1)
        manager._pipeline_cycle()
        cached = evidence_at_cycle()
        for name in (*names, "developer"):
            row = cached[name]
            assert row.source_cutoff_utc == _at(origin)
            assert row.observed_at_utc == _at(origin - (name == "lineage"))
            if name in names and not failure:
                assert set(row.raw_evidence_references) - set(original[name].raw_evidence_references)
            else:
                assert set(row.raw_evidence_references) & set(original[name].raw_evidence_references)
            assert CACHE_OBSERVATION_REUSED in row.reason_codes
            provenance = row.normalized_feature_values["gmgn_provenance"]
            assert provenance["freshness"] == ("FRESH" if mode == "fresh-cache" else "STALE")
            assert provenance["cache_age_seconds"] == seconds
            if failure:
                assert row.availability == "DEGRADED" and row.quality == 0
                assert f"PROVIDER_{failure}" in row.reason_codes
            else:
                assert row.availability == "PARTIAL"
        with closing(sqlite3.connect(manager.source_store.path)) as db:
            stored = db.execute(
                "SELECT component,observed_at_utc,persisted_at_utc,source_identity "
                "FROM signal_source_history_v1 WHERE token_address=? AND component IN ('holder','wallet','lineage') "
                "ORDER BY component", (FUSED_TOKEN,),
            ).fetchall()
        assert stored == [(name, _at(origin - (name == "lineage")), _at(origin), original[name].snapshot_id)
                          for name in sorted(names)]
        assert holder_at(21600) == "CONNECTED"
        assert holder_at(21601) == "STALE"
        assert len(calls) == call_count
        health = gmgn.status()["health"]
        if mode == "rolling-budget":
            assert health["budget_rejected"] == 2
        elif failure:
            assert health["failure_kinds"] == {failure: call_count - 2}
        assert manager.evidence_store.replay()["status"] == "MATCH"
        assert manager._drain_checkpoint(max_cycles=2, timeout_seconds=10)["identity"]["status"] == "MATCH"
        audit = manager._checkpoint(full_audit=True)["identity_audit"]
        assert audit["status"] == "MATCH" and audit["feature_snapshot_to_source_history_missing"] == 0
        clean = True
    finally:
        manager._close_pipeline(clean=clean)
    _transition(paths, "CLOSED")

    report = offline_replay_v1.offline_replay_campaign_v1(
        paths, work_dir=tmp_path / "replay", executed_code_head=HEAD,
    )
    assert report["status"] == "MATCH" and report["sources_unchanged"], report
    chain = report["chains"]["solana"]
    assert chain["expected_count"] == chain["actual_count"] >= 2
    print(f"GMGN {mode}: original observations at +{seconds}s, zero new holder/wallet/lineage rows, "
          f"holder STALE at +21601s, checkpoint and replay MATCH ({chain['actual_count']} Solana ledger rows)")


def test_local_differential(tmp_path, monkeypatch):
    policy = CampaignPolicyV1(duration_seconds=7200, gmgn_mode="disabled", minimum_free_disk_bytes=0)
    paths = create_campaign_v1("l", policy, repository_root=tmp_path,
                               code_head=HEAD, created_at_utc=_at(0))
    paths.market_root.mkdir(parents=True)
    with closing(sqlite3.connect(tmp_path / "data/trenches.db")) as db, db:
        ensure_intelligence_schema(db)
        db.execute("""INSERT INTO wallet_events(chain,timestamp,wallet,token,event_type,amount_usd,source,created_at)
                      VALUES('sol',?,'wallet-a',?,'BUY',10,'fixture',?)""", (_at(55), FUSED_TOKEN, _at(55)))
        db.execute("""INSERT INTO wallet_relations(chain,source_wallet,target_wallet,relation_type,token,
                                                 first_seen,last_seen,source)
                      VALUES('sol','wallet-a','wallet-b','same_source',?,?,?,'fixture')""",
                   (FUSED_TOKEN, _at(55), _at(55)))
        db.execute("""INSERT INTO capital_migrations(chain,source_token,destination_token,window_start,window_end,
                                                   wallet_count,capital_usd,confidence,created_at)
                      VALUES('sol','source',?,?,?,2,50,0.8,?)""", (FUSED_TOKEN, _at(50), _at(55), _at(55)))
    clock = [_at(60)]
    manager = _acquisition_manager(paths, clock, monkeypatch)

    def market(price):
        with closing(open_fused_v1(paths.market_db)) as fused, fused:
            append_fused_snapshot(fused, fused_snapshot(clock[0], price=price))

    try:
        market(2.0)
        manager._open_pipeline()
        clock[0] = _at(120)
        market(2.1)
        manager._pipeline_cycle()
        assert manager._drain_checkpoint(max_cycles=2, timeout_seconds=10)["identity"]["status"] == "MATCH"
        assert manager._checkpoint(full_audit=True)["identity_audit"]["status"] == "MATCH"
        with closing(sqlite3.connect(manager.source_store.path)) as db:
            local = db.execute("""SELECT component, COUNT(*) FROM signal_source_history_v1
                                 WHERE source_name IN ('canonical_wallet_events_at_t',
                                     'canonical_wallet_relations_at_t','canonical_cme_at_t')
                                 GROUP BY component ORDER BY component""").fetchall()
        with closing(sqlite3.connect(paths.runtime_root("solana") / "ledger/shadow-decisions.sqlite3")) as db:
            decisions = db.execute(
                "SELECT evaluated_at_utc,analytical_decision,risk_decision FROM shadow_decision_ledger_v1 ORDER BY sequence",
            ).fetchall()
        with closing(sqlite3.connect(paths.intake_root("solana") / "bridge-state.sqlite3")) as db:
            ordered_triggers = db.execute("""SELECT evaluated_at_utc,trigger_id,trigger_json
                                             FROM decision_intake_trigger_v1 ORDER BY evaluated_at_utc,durable_order""").fetchall()
        assert len(ordered_triggers) == len(decisions) == 10
        assert {(verdict, risk) for _, verdict, risk in decisions} == {("WATCH", "DEFER")}
        assert [json.loads(raw)["trigger_kind"] for at, _, raw in ordered_triggers if at == _at(120)].count(
            "SOURCE_UPDATE"
        ) == 1
    finally:
        manager._close_pipeline(clean=True)
    _transition(paths, "CLOSED")
    replay = offline_replay_v1.offline_replay_campaign_v1(paths, work_dir=tmp_path / "replay", executed_code_head=HEAD)
    assert replay["status"] == "MATCH" and replay["code_head_match"] and replay["sources_unchanged"]
    assert replay["chains"]["solana"]["actual_count"] == len(decisions)
    assert local == [(name, 1) for name in ("activity", "lineage", "migration", "wallet")]


def test_payloadless_gmgn_security_passes_checkpoint_and_offline_replay(tmp_path, monkeypatch):
    class RateLimitedSecurityRpc(PrimaryRpc):
        def acquire_security(self, _token, *, limit=None):
            raise ProviderRateLimited("fixture quota")

    clock = [_at(0)]
    optional = GMGNComponentEvidenceV1(
        None, {"gmgn_security": {"is_honeypot": False}}, "PARTIAL", 0.6,
        ("token/security",), ("GMGN_OPTIONAL_ENRICHMENT", "SECURITY_COMPLEMENTS_PRIMARY_RPC"),
        None, None, ("raw:security",),
    )
    monkeypatch.setenv("GMGN_API_KEY", "fixture")
    monkeypatch.setattr(campaign, "GMGNEvidenceProviderV1", lambda **_: _fake_gmgn("security", optional))
    policy = CampaignPolicyV1(duration_seconds=3600, checkpoint_interval_seconds=300, gmgn_mode="enabled")
    paths = create_campaign_v1("campaign-1", policy, repository_root=tmp_path, code_head=HEAD,
                               created_at_utc=clock[0])
    paths.market_root.mkdir(parents=True)
    with closing(open_fused_v1(paths.market_db)) as fused, fused:
        append_fused_snapshot(fused, fused_snapshot(clock[0]))
    sqlite3.connect(tmp_path / "data/trenches.db").close()
    manager = _acquisition_manager(paths, clock, monkeypatch, RateLimitedSecurityRpc)
    clean = False
    try:
        manager._open_pipeline()
        clock[0] = _at(60)
        drain = manager._drain_checkpoint(max_cycles=1, timeout_seconds=10)
        assert drain["identity"]["status"] == "MATCH"
        checkpoint = manager._checkpoint(full_audit=True)
        assert checkpoint["identity_audit"]["status"] == "MATCH"
        security, = (row for row in manager.evidence_store.snapshots()
                     if row.component_name == "security" and row.availability != "PENDING")
        assert security.token_address == FUSED_TOKEN
        assert security.availability == "MISSING"
        assert "PAYLOAD_ABSENT" in security.reason_codes
        clean = True
    finally:
        manager._close_pipeline(clean=clean)
    _transition(paths, "CLOSED")

    report = offline_replay_v1.offline_replay_campaign_v1(
        paths, work_dir=tmp_path / "replay", executed_code_head=HEAD,
    )
    assert report["status"] == "MATCH" and report["sources_unchanged"] is True, report
    assert all(value["status"] == "MATCH" for value in report["chains"].values())
    chain = report["chains"]["solana"]
    assert chain["expected_count"] == chain["actual_count"] > 0
    with SignalSourceHistoryReaderV1(tmp_path / "replay/solana/inputs/source-history.sqlite3") as history:
        assert history.latest_at_or_before(
            component="security", chain="solana", network="mainnet",
            token_address=FUSED_TOKEN, evaluated_at_utc=clock[0],
        ) is None


def _interrupt_after_wallet_history(root):
    append_history = SignalSourceHistoryStoreV1.append

    def append_and_exit(store, **kwargs):
        record_id = append_history(store, **kwargs)
        if kwargs["component"] == "wallet":
            os._exit(73)
        return record_id

    with pytest.MonkeyPatch.context() as patch:
        paths = campaign.CampaignPathsV1.create("campaign-1", root)
        manager = _acquisition_manager(paths, [_at(10)], patch)
        patch.setattr(SignalSourceHistoryStoreV1, "append", append_and_exit)
        manager._open_pipeline()


def test_finalization_after_wallet_history_commit_and_candidate_supersession(tmp_path, monkeypatch):
    policy = CampaignPolicyV1(duration_seconds=3600, checkpoint_interval_seconds=300,
                              gmgn_mode="disabled", max_concurrency=1)
    paths = create_campaign_v1("campaign-1", policy, repository_root=tmp_path, code_head=HEAD,
                               created_at_utc=_at(0))
    paths.market_root.mkdir(parents=True)
    original = fused_snapshot(_at(0))
    with closing(open_fused_v1(paths.market_db)) as fused, fused:
        append_fused_snapshot(fused, original)
    with closing(sqlite3.connect(tmp_path / "data/trenches.db")) as intelligence, intelligence:
        ensure_intelligence_schema(intelligence)
        intelligence.execute(
            """INSERT INTO wallet_events(chain, wallet, token, tx_hash, event_type,
                   amount_usd, timestamp, source, created_at)
               VALUES ('sol', 'wallet-a', ?, 'tx-1', 'BUY', 8, ?, 'fixture', ?)""",
            (FUSED_TOKEN, _at(2), _at(2)),
        )

    test_dir = Path(__file__).resolve().parent
    repo = test_dir.parents[1]
    with subprocess.Popen(
        [sys.executable, "-c", "import sys; from test_offline_replay_v1 import "
         "_interrupt_after_wallet_history; _interrupt_after_wallet_history(sys.argv[1])", str(tmp_path)],
        env={**os.environ, "PYTHONPATH": os.pathsep.join(map(str, (test_dir, repo / "src", repo)))},
    ) as interrupted:
        try:
            assert interrupted.wait(timeout=20) == 73
        except subprocess.TimeoutExpired:
            interrupted.kill()
            raise

    newer = fused_snapshot(_at(20), price=2.2)
    with closing(open_fused_v1(paths.market_db)) as fused, fused:
        append_fused_snapshot(fused, newer)

    clock = [_at(30)]
    manager = _acquisition_manager(paths, clock, monkeypatch)
    manager.market_process = interrupted  # The fixture has a reaped child and no live collector.
    try:
        manager._open_pipeline()
        assert {plan["plan"]["candidate"]["source_identity"] for plan in manager.evidence_store.plans()} == {
            original.snapshot.identity.snapshot_id, newer.snapshot.identity.snapshot_id,
        }
        clock[0] = _at(100)
        assert manager._drain_checkpoint(max_cycles=3, timeout_seconds=15)["identity"]["status"] == "MATCH"
        clock[0] = _at(240)
        campaign._finalization_transition(paths, "STOP_REQUESTED")
        final = manager._run_finalization([])
        assert final["durable_counts"]["feature_snapshots_pending"] == 0
        report = json.loads((paths.root / "reports/final-report.json").read_text(encoding="utf-8"))
        assert report["replay_status"] == "MATCH"
    finally:
        if not manager._pipeline_closed:
            manager._close_pipeline(clean=False)


@pytest.fixture
def versioned_campaign(tmp_path, monkeypatch, request):
    scenario = getattr(request, "param", "rpc")
    optional = scenario == "optional"
    watch = scenario == "profile-watch"
    certified = scenario in {"certified", "certified-originals"}
    lookups = certified or scenario == "profile-discard-sample-v2-lookups"
    sampled_v2 = lookups or scenario in {"profile-discard-sample-v2", "sample-originals"}
    reference_v2 = sampled_v2 or scenario == "profile-reference-v2"
    sample = sampled_v2 or scenario == "profile-discard-sample"
    admission_digests = (dict.fromkeys(campaign.CHAINS, starter(tmp_path)["digest"])
                         if scenario in {"profile", "profile-watch"} or sample or reference_v2 else None)
    policy = CampaignPolicyV1(duration_seconds=3600, gmgn_mode="enabled" if optional else "disabled",
                              minimum_free_disk_bytes=0,
                              candidate_register=sample, discard_sample_requests_per_hour=(12 if reference_v2 else 0)
                              if sample else None, reference_scheduler="v2" if reference_v2 else "v1",
                              liquidity_loss_verification=lookups, close_certification=certified,
                              liquidity_adjudication=certified,
                              capture_market_originals=scenario in {"certified-originals", "sample-originals"},
                              reference_requests_per_minute=1 if sample and not reference_v2 else None,
                              admitted_token_watch=AdmittedTokenWatchPolicyV1(60, 10, 2, 0, 60, 60) if watch else None)
    if policy.close_certification:
        monkeypatch.setattr(offline_replay_v1, "executing_tree_clean_v1", lambda: True)
        policy = replace(policy, finalization_timeout_seconds=4200.0)
    paths = create_campaign_v1(
        "versioned", policy, repository_root=tmp_path, code_head=HEAD, created_at_utc=market_time(0),
        evidence_provenance_version=EVIDENCE_PROVENANCE_VERSION_V1, admission_digests=admission_digests,
    )
    monkeypatch.setattr(campaign, "_git_head", lambda: HEAD)
    paths.market_root.mkdir(parents=True)
    for chain in campaign.CHAINS:
        market_snapshot(paths.market_db, chain, 5, published=6, bound_cut=True)
    clock = [market_time(10)]
    with closing(sqlite3.connect(tmp_path / "data/trenches.db")) as db, db:
        if optional:
            ensure_intelligence_schema(db)
            db.execute(
                """INSERT INTO wallet_events(chain,timestamp,wallet,token,event_type,amount_usd,tx_hash,source,created_at)
                   VALUES('sol',?,'wallet-a',?,'BUY',10,'tx-a','fixture',?)""",
                (market_time(3), MARKET_TOKENS["solana"], market_time(3)),
            )
            db.execute(
                """INSERT INTO capital_migrations(chain,source_token,destination_token,window_start,window_end,
                                                   wallet_count,capital_usd,confidence,created_at)
                   VALUES('sol','source',?,?,?,2,50,0.8,?)""",
                (MARKET_TOKENS["solana"], market_time(2), market_time(3), market_time(3)),
            )
    if optional:
        class Client:
            def run(self, args, **_):
                address = args[args.index("--address") + 1]
                data = dict(INFO if args[1] == "info" else SECURITY, address=address)
                if args[1] == "info":
                    data["dev"] = {**data["dev"], "fund_from_ts": market_time(4)}
                return GMGNResponse(data, "", "", 0)

        gmgn = GMGNEvidenceProviderV1(
            client=Client(), enabled=True, min_interval_seconds=0, wall_clock=lambda: clock[0],
        )
        monkeypatch.setenv("GMGN_API_KEY", "fixture")
        monkeypatch.setattr(campaign, "GMGNEvidenceProviderV1", lambda **_: gmgn)
    manager = _acquisition_manager(paths, clock, monkeypatch, lambda: SolanaTokenEvidenceClientV1(
        "https://rpc.invalid", opener=MetadataRpcOpener(malformed=optional), wall_clock=lambda: clock[0],
    ), watch_provider=SimpleNamespace(provider_id=FIXTURE_PROVIDER, fetch_prices=lambda **_: ()) if watch else None)
    if sample:
        register = paths.root / candidate_journal.REGISTER_FILENAME
        candidate_journal.enable_discard_sample(register, paths.campaign_id)
        token = selected_token(paths.campaign_id)
        candidate_journal.record([
            ("discovery", "cycle", "sol", token, "fixture-pool" if reference_v2 else None,
             "fixture", market_time(1), None, None,
             "DISCARDED", "CANDIDATE_CAP", 250, {"venue": "fixture-dex", "pool_age_seconds": 900}),
        ], register)
    if sample or reference_v2:
        reference = manager._reference_collector()
        reference.clock = lambda: clock[0]
        reference.fetch = lambda pools, **kwargs: ({}, "TIMEOUT", None)
        if lookups:
            reference.fetch_token_pools = lambda _: pytest.fail("fixture must stay offline")
        monkeypatch.setattr(manager, "_reference_collector", lambda: reference)
    with subprocess.Popen([sys._base_executable, "-c", "import sys; sys.stdin.read()"],
                          stdin=subprocess.PIPE) as process:
        manager._market_launch_time = psutil.Process(process.pid).create_time()
        process.communicate(timeout=10)
    manager.market_process = process
    try:
        manager._open_pipeline()
        clock[0] = market_time(20)
        assert manager._drain_checkpoint()["identity"]["status"] == "MATCH"
        checkpoint = manager._checkpoint()
        assert checkpoint["identity_audit"]["status"] == "MATCH"
        yield paths, manager, clock
    finally:
        if not manager._pipeline_closed:
            manager._close_pipeline(clean=False)


@pytest.fixture
def versioned_closed_campaign(versioned_campaign):
    paths, manager, clock = versioned_campaign
    clock[0] = market_time(45)
    campaign._finalization_transition(paths, "STOP_REQUESTED")
    final = manager._run_finalization([])
    manager._publish_close(final, [])
    assert campaign._read_json(paths.lifecycle)["state"] == "CLOSED"
    return paths


def test_versioned_close_certifies_outcomes_across_pages(versioned_campaign, monkeypatch):
    paths, manager, clock = versioned_campaign
    monkeypatch.setattr(evidence_proof, "STRICT_RECORD_ROWS", 1)
    clock[0] = market_time(1800)
    campaign._finalization_transition(paths, "STOP_REQUESTED")
    final = manager._run_finalization([])
    manager._publish_close(final, [])
    proof = final["identity_audit"]
    assert campaign._read_json(paths.lifecycle)["state"] == "CLOSED"
    assert proof["status"] == "MATCH"
    assert all(proof["streams"][f"{chain}.outcomes"]["cut"] > 1 for chain in campaign.CHAINS), proof


def test_solana_scope_starts_checkpoints_closes_and_replays(tmp_path, monkeypatch):
    from datetime import datetime, timedelta, timezone

    from m3m3.campaign.local_settings_v1 import LocalSettingsStoreV1
    from m3m3.campaign.signal_expiry_sample_v1 import sample_signal_expirations_v1
    from m3m3.dashboard import read_model_v1 as dashboard

    clock = [canonical_utc(market_time(0))]
    pipeline_overrun = False

    def monotonic():
        nonlocal pipeline_overrun
        now = time.monotonic()
        if pipeline_overrun:
            pipeline_overrun = False
            return now - 60
        return now

    monkeypatch.setattr(campaign, "time", SimpleNamespace(monotonic=monotonic, sleep=time.sleep))
    monkeypatch.setattr(campaign, "_repo_root", lambda: tmp_path)
    monkeypatch.setattr(campaign, "_git_head", lambda: HEAD)
    monkeypatch.setattr(campaign, "utc_now", lambda: clock[0])
    monkeypatch.setattr(LocalSettingsStoreV1, "campaign_policy_overrides",
                        lambda self: {"minimum_free_disk_bytes": 0})

    manager_class = campaign.ProspectiveCalibrationCampaignV1
    rpc = MetadataRpcOpener()
    watch_chains = []

    class Watch:
        provider_id = campaign.COINGECKO_DEMO_PROVIDER

        def fetch_prices(self, *, tokens):
            watch_chains.extend(token.chain for token in tokens)
            return ()

    monkeypatch.setattr(campaign.CoinGeckoDemoPriceProviderV1, "from_local_settings", lambda _: Watch())

    def start_market(manager):
        assert manager._market_command()[-2:] == ["--chains", "solana"]
        paths = manager.paths
        paths.market_root.mkdir(parents=True)
        market_snapshot(paths.market_db, "solana", 5, published=6, bound_cut=True)
        with closing(sqlite3.connect(tmp_path / "data/trenches.db")):
            pass
        clock[0] = canonical_utc(market_time(10))
        with subprocess.Popen([sys._base_executable, "-c", "import sys; sys.stdin.read()"],
                              stdin=subprocess.PIPE) as process:
            manager._market_launch_time = psutil.Process(process.pid).create_time()
            process.communicate(timeout=10)
        manager.market_process = process
        config = manager._market_config()
        campaign._atomic_json(config.paths.state_file, {
            "state": "STOPPED", "supervisor_pid": process.pid, "process_create_time": manager._market_launch_time,
            "config": config.public_payload(),
            "workers": {name: {"state": "STOPPED", "last_exit_code": 0, "pid": process.pid}
                        for name in ("native", "fusion")},
        })

    def open_manager(paths, policy):
        assert policy.chains == ("solana",)
        # Reuse the fixture RPC transport and repository isolation with the real manager.
        with monkeypatch.context() as constructor:
            constructor.setattr(campaign, "ProspectiveCalibrationCampaignV1", manager_class)
            manager = _acquisition_manager(paths, clock, monkeypatch, lambda: SolanaTokenEvidenceClientV1(
                "https://rpc.invalid", opener=rpc, wall_clock=lambda: clock[0],
            ))
        monkeypatch.setattr(manager, "_start_market", lambda: start_market(manager))

        def advance(_):
            nonlocal pipeline_overrun
            if clock[0] == canonical_utc(market_time(10)):
                clock[0] = canonical_utc(market_time(311))
                # Backdate the next cycle start beyond the old shared checkpoint budget.
                pipeline_overrun = True
            elif clock[0] == canonical_utc(market_time(311)):
                clock[0] = canonical_utc(market_time(312))
            else:
                campaign._atomic_json(manager.paths.stop_request, {"requested_at_utc": clock[0]})

        monkeypatch.setattr(manager, "_wait_for_pipeline_cycle", advance)
        return manager

    monkeypatch.setattr(campaign, "ProspectiveCalibrationCampaignV1", open_manager)
    profile = starter(tmp_path)["digest"]
    assert campaign.main([
        "start", "--campaign-id", "scope", "--chains", "solana", "--foreground", "--gmgn-mode", "disabled",
        "--duration-seconds", "900", "--checkpoint-interval", "120",
        "--admission-profile-solana", profile, "--admitted-token-watch", campaign.COINGECKO_DEMO_PROVIDER,
        "--evidence-provenance-version", EVIDENCE_PROVENANCE_VERSION_V1,
        "--max-runtime-queued-triggers", "50", "--signal-validity-seconds", "300",
    ]) == 0
    paths = campaign.CampaignPathsV1.create("scope", tmp_path)
    lifecycle = campaign.campaign_status_v1(paths)
    assert lifecycle["state"] == "CLOSED"
    assert "RUNTIME_LOAD_REJECTIONS_UNMEASURABLE" not in lifecycle["readiness_blockers"]
    checkpoint = campaign._read_json(paths.checkpoint_latest)
    assert canonical_utc(market_time(311)) in {
        campaign._read_json(archive)["recorded_at_utc"] for archive in paths.checkpoint_dir.glob("*.json")
    }
    assert set(checkpoint["durable_counts"]["runtime_queue"]) == {"solana"}
    assert checkpoint["identity_audit"]["status"] == "MATCH"
    close = campaign._read_json(paths.finalization)
    assert close["finalization_status"] == "COMPLETE"
    drain = campaign._read_json(paths.stop_seal)["drain_proof"]
    assert set(drain["capture"]) == {"solana"}
    assert set(drain["blocking_by_component"].values()) == {0}
    for name in ("replay.json", "rolling-replay.json"):
        assert set(campaign._read_json(paths.root / "reports" / name)["chains"]) == {"solana"}
    assert all(not root.exists() for root in (paths.intake_root("robinhood"), paths.runtime_root("robinhood"),
                                              paths.prospective_root("robinhood")))
    now = datetime.now(timezone.utc) + timedelta(days=1)
    monkeypatch.setattr(dashboard, "_utc_now", lambda: now)
    status = dashboard.DashboardReadModelV1(tmp_path, paths.campaign_id).status()
    assert status["run_status"] == "CLOSED"
    assert status["chain_scope"] == ["solana"]
    assert status["replay_status"] == "MATCH"
    assert status["counts"]["decisions"] > 0
    assert rpc.calls
    assert set(watch_chains) == {"solana"}

    def replay(work_dir, **kwargs):
        return offline_replay_v1.offline_replay_campaign_v1(
            paths, work_dir=tmp_path / work_dir, executed_code_head=HEAD, **kwargs,
        )

    result = replay("offline")
    assert result["status"] == "MATCH" and result["sources_unchanged"]
    assert result["chain_scope"] == ["solana"]
    assert set(result["chains"]) == {"solana"} and result["chains"]["solana"]["actual_count"] > 0
    assert set(sample_signal_expirations_v1(paths, seed="scope", limit=1)["chains"]) == {"solana"}
    with pytest.raises(ValueError, match="OFFLINE_REPLAY_CHAIN_OUTSIDE_CAMPAIGN_SCOPE"):
        replay("out-of-scope", chains=("robinhood",))
    (paths.prospective_root("solana") / "capture-state.sqlite3").unlink()
    with pytest.raises(ValueError, match="OFFLINE_REPLAY_REQUIRED_ARTIFACT_MISSING:capture-state.sqlite3"):
        replay("missing")
    (paths.root / "reports/replay.json").unlink()
    assert dashboard.DashboardReadModelV1(tmp_path, paths.campaign_id).status()["replay_status"] == "INCOMPLETE"


def _stopped_market(manager, clock, seconds):
    clock[0] = canonical_utc(market_time(seconds))
    config = manager._market_config()
    pid = manager.market_process.pid
    campaign._atomic_json(config.paths.state_file, {
        "state": "STOPPED", "supervisor_pid": pid, "process_create_time": manager._market_launch_time,
        "config": config.public_payload(),
        "workers": {name: {"state": "STOPPED", "last_exit_code": 0, "pid": pid} for name in ("native", "fusion")},
    })


def _request_versioned_close(manager, clock, *, seconds=45):
    _stopped_market(manager, clock, seconds)
    manager._request_close([])
    campaign._transition(manager.paths, "STOPPING")


@pytest.mark.parametrize("versioned_campaign", ["profile"], indirect=True)
def test_versioned_proof_accepts_filtered_market_rows(versioned_campaign, tmp_path):
    paths, manager, clock = versioned_campaign
    filtered = {chain: market_snapshot(paths.market_db, chain, 25, liquidity=5000, published=26, bound_cut=True)
                for chain in campaign.CHAINS}
    clock[0] = market_time(30)
    manager._pipeline_cycle()
    for chain, row_id in filtered.items():
        with closing(sqlite3.connect(paths.intake_root(chain) / "bridge-state.sqlite3")) as db:
            data, = db.execute("SELECT payload_json FROM decision_intake_admission_v1 WHERE source_row_id=?",
                               (row_id,)).fetchone()
        receipt = json.loads(data)
        assert receipt["verdict"]["state"] == "FILTERED"
        assert receipt["history_record_ids"] == receipt["trigger_ids"] == []
    _request_versioned_close(manager, clock)
    final = manager._run_finalization([])
    manager._publish_close(final, [])
    assert campaign._read_json(paths.lifecycle)["state"] == "CLOSED"
    replay = offline_replay_v1.offline_replay_campaign_v1(paths, work_dir=tmp_path / "replay", executed_code_head=HEAD)
    assert replay["status"] == "MATCH" and replay["sources_unchanged"]


@pytest.mark.parametrize("versioned_campaign", ["profile-discard-sample"], indirect=True)
def test_versioned_close_and_offline_replay_certify_discard_sample(versioned_campaign, tmp_path):
    paths, manager, clock = versioned_campaign
    clock[0] = market_time(45)
    _request_versioned_close(manager, clock)
    final = manager._run_finalization([])
    manager._publish_close(final, [])
    sealed = json.loads((paths.root / "reports/final-report.json").read_text(encoding="utf-8"))["discard_sample"]
    assert sealed["status"] == "COMPLETE", sealed
    selected = selected_token(paths.campaign_id)
    with closing(sqlite3.connect(paths.root / "outcome-reference.sqlite3")) as db:
        assert db.execute("SELECT DISTINCT token,entry_reason,outcome_reason FROM sampled_non_admitted").fetchall() == [
            (selected, "NO_POOL_AT_T", "NOT_MATURED"),
        ]
    assert not any((paths.root / f"{candidate_journal.REGISTER_FILENAME}{suffix}").exists()
                   for suffix in ("-wal", "-shm"))
    report = offline_replay_v1.offline_replay_campaign_v1(paths, work_dir=tmp_path / "replay", executed_code_head=HEAD)
    assert report["status"] == "MATCH" and report["sources_unchanged"], report
    assert report["discard_sample"] == {"status": "MATCH", "evidence": sealed}

    # Goldens captured at 8451b85. Normalize the checkout path, line endings,
    # and replay's execution-dependent telemetry and evidence heads.
    contract = json.loads(paths.contract.read_bytes())
    digest = contract.pop("contract_digest")
    assert digest == canonical_digest(contract)

    def relative_roots(value):
        if isinstance(value, dict):
            return {key: relative_roots(path) for key, path in value.items()}
        return Path(value).relative_to(paths.repository_root).as_posix()

    contract["roots"] = relative_roots(contract["roots"])
    assert canonical_digest(contract) == "d74698b455801ce4e19d2633bd91fa0e14fdf605cca934d31ffa9bb10a8ac46a"
    for chain, expected in (
        ("solana", "ff26552f20b73a93e52146919b1b6f409a7ac5ace91b721b53d2881203f518d3"),
        ("robinhood", "780e62b9bb8f3d91095c9c9644f2d5fe417d83fdc15f37e4f48be43c06f6d35e"),
    ):
        bridge = paths.intake_root(chain) / "bridge-state.sqlite3"
        with closing(sqlite3.connect(bridge.as_uri() + "?mode=ro&immutable=1", uri=True)) as db:
            receipts = db.execute("SELECT CAST(payload_json AS BLOB) FROM decision_intake_admission_v1 ORDER BY sequence")
            assert sha256(b"\n".join(payload for payload, in receipts)).hexdigest() == expected
    close_bytes = (paths.root / "reports/outcome-reference.json").read_bytes().replace(b"\r\n", b"\n")
    assert sha256(close_bytes).hexdigest() == "8733bcdce73c1ae9d3f652570d36a793cbc3ba2ce4a2f323450ff17a56a7d502"
    coverage = json.loads((paths.root / "reports/reference-coverage.json").read_bytes())
    assert coverage["status"] == "COMPLETE"
    assert any(row["cohort"] == "sampled_non_admitted" and row["origins"] == 1 for row in coverage["rows"])
    assert type(report["executed_tree_clean"]) is bool
    portable = {key: value for key, value in report.items()
                if key not in {"replayed_at_utc", "work_dir", "evidence_prefix_heads", "source_file_counts",
                               "executed_tree_clean"}}
    portable["chains"] = {chain: {key: value for key, value in result.items() if key not in {"wall_seconds", "performance"}}
                          for chain, result in report["chains"].items()}
    assert canonical_digest(portable) == "970131600b50e0b27a66c7044ee28beab2f7b3f081ba611cfea2d147b1a30834"

    register = paths.root / candidate_journal.REGISTER_FILENAME
    with closing(sqlite3.connect(register)) as db, db:
        db.execute("UPDATE discard_sample_draws SET selected=0 WHERE token=?", (selected,))
    report = offline_replay_v1.offline_replay_campaign_v1(paths, work_dir=tmp_path / "damaged", executed_code_head=HEAD)
    assert report["status"] == "ERROR" and report["sources_unchanged"]
    assert report["discard_sample"]["error"] == "ValueError: DISCARD_SAMPLE_DRAW_MISMATCH"


@pytest.mark.parametrize("versioned_campaign", ["profile-reference-v2", "profile-discard-sample-v2"], indirect=True)
def test_versioned_close_and_offline_replay_certify_scheduler_v2(versioned_campaign, tmp_path):
    paths, manager, clock = versioned_campaign
    notified = Event()
    sampled = manager.policy.discard_sample_requests_per_hour is not None
    reference = manager.reference_outcomes

    def fetch(pools):
        notified.set()
        return {}, "TIMEOUT", None

    reference.fetch = fetch
    clock[0] = market_time(75)
    if sampled:
        assert notified.wait(6)
    _request_versioned_close(manager, clock, seconds=100)
    final = manager._run_finalization([])
    manager._publish_close(final, [])
    contract = json.loads(paths.contract.read_bytes())
    assert contract["policy"]["reference_scheduler"] == "v2"
    assert contract["policy"]["reference_requests_per_hour"] == 60
    sealed = json.loads((paths.root / "reports/final-report.json").read_bytes())["reference_scheduler"]
    assert sealed["status"] == "COMPLETE" and sealed["requests"] == int(sampled)
    report = offline_replay_v1.offline_replay_campaign_v1(paths, work_dir=tmp_path / "replay", executed_code_head=HEAD)
    assert report["status"] == "MATCH" and report["sources_unchanged"], report
    assert report["reference_scheduler"] == {"status": "MATCH", "evidence": sealed}
    assert ("discard_sample" in report) is sampled
    if sampled:
        with closing(sqlite3.connect(reference.path)) as db, db:
            db.execute("UPDATE requests SET pools_json='[\"unexpected\"]'")
        damaged = offline_replay_v1.offline_replay_campaign_v1(paths, work_dir=tmp_path / "damaged", executed_code_head=HEAD)
        assert damaged["status"] == "ERROR" and damaged["sources_unchanged"]
        assert damaged["reference_scheduler"]["error"] == "ValueError: REFERENCE_V2_BATCH_MISMATCH"


@pytest.mark.parametrize("versioned_campaign", ["profile-discard-sample-v2-lookups"], indirect=True)
def test_offline_replay_reports_mismatch_for_lookup_inside_a_request_cooldown(versioned_campaign, tmp_path):
    paths, manager, clock = versioned_campaign
    reference = manager.reference_outcomes
    requested = Event()

    def fetch(pools):
        requested.set()
        return {}, "TIMEOUT", None

    reference.fetch = fetch
    clock[0] = market_time(75)
    assert requested.wait(6)
    _request_versioned_close(manager, clock, seconds=100)
    final = manager._run_finalization([])
    manager._publish_close(final, [])
    replay = offline_replay_v1.offline_replay_campaign_v1
    assert replay(paths, work_dir=tmp_path / "replay", executed_code_head=HEAD)["status"] == "MATCH"
    with closing(sqlite3.connect(reference.path)) as db, db:
        slot = reference._record_slot(db, (market_time(90), 1, 0, None), "WAIT_FOR_BATCH")
        db.execute("""INSERT INTO reference_liquidity_lookups_v1
                      (slot_id,token,pool,kind,point,zero_request_id,started_at)
                      VALUES(?,'fixture','fixture','admitted','exit_300',1,?)""", (slot, market_time(90)))
    damaged = replay(paths, work_dir=tmp_path / "damaged", executed_code_head=HEAD)
    assert damaged["status"] == "MISMATCH" and damaged["sources_unchanged"]
    assert damaged["reference_scheduler"] == {"status": "MISMATCH", "error": "REFERENCE_V2_COMBINED_PACING_MISMATCH"}


@pytest.mark.parametrize("versioned_campaign", ["profile-watch"], indirect=True)
def test_offline_replay_keeps_closed_watch_store_quiescent(versioned_campaign, tmp_path):
    paths, manager, clock = versioned_campaign
    _request_versioned_close(manager, clock)
    final = manager._run_finalization([])
    manager._publish_close(final, [])
    feature = paths.feature_root / "feature-evidence.sqlite3"
    sidecars = [feature.with_name(feature.name + suffix) for suffix in ("-wal", "-shm")]
    assert not any(sidecar.exists() for sidecar in sidecars)

    replay = offline_replay_v1.offline_replay_campaign_v1(paths, work_dir=tmp_path / "replay", executed_code_head=HEAD)

    assert replay["status"] == "MATCH" and replay["sources_unchanged"], replay["chains"]
    assert not any(sidecar.exists() for sidecar in sidecars)


@pytest.mark.parametrize("versioned_campaign", ["profile-watch"], indirect=True)
def test_versioned_drain_and_replay_verify_high_precision_watch_price(versioned_campaign, tmp_path):
    paths, manager, clock = versioned_campaign
    market_snapshot(paths.market_db, "solana", 25, published=26, bound_cut=True)
    feature = paths.feature_root / "feature-evidence.sqlite3"
    price = "0.00010148093340152762863070651913048239637752741289915848956605905"
    with closing(sqlite3.connect(feature)) as db, db:
        db.execute("INSERT INTO admitted_watch_price_v1 VALUES(?,?,?,?,?,?,?,?)", (
            "solana", "mainnet", MARKET_TOKENS["solana"], canonical_utc(market_time(320)),
            canonical_utc(market_time(321)), price, "b" * 64, 1,
        ))

    clock[0] = market_time(330)
    _, drain = manager._live_checkpoint(time.monotonic(), full_audit=False)
    stream = drain["identity"]["streams"]["solana.outcomes"]
    assert stream["status"] == "MATCH" and stream["remaining"] == 0 and stream["rows"] > 0
    outcome_db = capture.ProspectiveCapturePathsV1.from_root(paths.prospective_root("solana")).outcome_db
    with closing(sqlite3.connect(outcome_db)) as db:
        payload, = db.execute("SELECT content_json FROM outcome_observation_v1 ORDER BY sequence LIMIT 1").fetchone()
    target = json.loads(payload)["target_evidence"]["point"]
    assert target["source_name"] == WATCH_SOURCE_V1
    assert target["metrics"]["price_usd"] == "0.0001014809334015276286307065191"

    _request_versioned_close(manager, clock, seconds=345)
    final = manager._run_finalization([])
    manager._publish_close(final, [])
    replay = offline_replay_v1.offline_replay_campaign_v1(paths, work_dir=tmp_path / "replay", executed_code_head=HEAD)
    assert replay["status"] == "MATCH" and replay["sources_unchanged"], replay["chains"]

    # Changing a digit outside the persisted precision still changes the source identity.
    with closing(sqlite3.connect(feature)) as db, db:
        db.execute("PRAGMA journal_mode=DELETE")
        db.execute("UPDATE admitted_watch_price_v1 SET price_usd=?", (price[:-1] + "6",))
    with pytest.raises(ValueError, match="EVIDENCE_PREFIX_UNCERTIFIED.*EVIDENCE_OUTCOME_PRICE_DIGEST"):
        offline_replay_v1.offline_replay_campaign_v1(paths, work_dir=tmp_path / "changed", executed_code_head=HEAD)


@pytest.mark.parametrize("versioned_campaign,reopen", [("rpc", False), ("profile", True)],
                         ids=["direct", "reopened-profile"], indirect=["versioned_campaign"])
def test_versioned_close_accounts_for_interrupted_capture(versioned_campaign, reopen, tmp_path, monkeypatch):
    paths, manager, clock = versioned_campaign
    source_id = market_snapshot(paths.market_db, "solana", 25, swaps=80, published=26, bound_cut=True)
    state = manager.bridges["solana"].state
    capture = {}
    record_source = state.record_source

    def interrupt_source(**source):
        if source["source_row_id"] == source_id:
            capture.update(source)
            raise RuntimeError("fixture capture interruption")
        return record_source(**source)

    clock[0] = market_time(30)
    with monkeypatch.context() as interrupted:
        interrupted.setattr(state, "record_source", interrupt_source)
        with pytest.raises(RuntimeError, match="fixture capture interruption"):
            manager._pipeline_cycle()
    assert not state.is_processed("FUSED_SNAPSHOTS", source_id)
    assert len(capture["metadata"]["history_record_ids"]) == 3
    live = campaign_evidence_proof_v1(paths, campaign.CHAINS)
    assert live["streams"]["solana.history"]["remaining"] == 3
    _request_versioned_close(manager, clock)
    if reopen:
        pid = manager.market_process.pid
        campaign._atomic_json(paths.manager_pid, {
            "campaign_id": paths.campaign_id, "pid": pid, "process_create_time": manager._market_launch_time,
        })
        campaign._transition(paths, "STOPPING", manager_pid=pid)
        manager._close_pipeline(clean=False)
        reopened = campaign.ProspectiveCalibrationCampaignV1(paths)
        assert reopened.resume_close() == 0
    else:
        final = manager._run_finalization([])
        manager._publish_close(final, [])
    assert campaign._read_json(paths.lifecycle)["state"] == "CLOSED"
    disposition = campaign._read_json(paths.stop_seal)["evidence_prefix_heads"]["producer_disposition"]["solana.history"]
    assert disposition["code"] == "NOT_ADMITTED_AT_CUT" and disposition["count"] == 3
    assert disposition["capture"]["source_row_id"] == source_id
    assert [row["id"] for row in disposition["rows"]] == capture["metadata"]["history_record_ids"]
    assert all(len(row["digest"]) == 64 for row in disposition["rows"])
    with closing(sqlite3.connect(paths.intake_root("solana") / "bridge-state.sqlite3")) as db:
        assert db.execute("SELECT 1 FROM decision_intake_processed_source_v1 WHERE source_row_id=?",
                          (source_id,)).fetchone() is None
    replay = offline_replay_v1.offline_replay_campaign_v1(paths, work_dir=tmp_path / "replay", executed_code_head=HEAD)
    assert replay["status"] == "MATCH" and replay["sources_unchanged"]
    assert replay["evidence_prefix_heads"]["producer_disposition"]["solana.history"] == disposition
    if not reopen:
        with closing(sqlite3.connect(paths.intake_root("solana") / "bridge-state.sqlite3")) as db, db:
            db.execute("DELETE FROM dib_history_capture_v1")
        with pytest.raises(ValueError, match="EVIDENCE_PREFIX_UNCERTIFIED.*EVIDENCE_HISTORY_ORIGIN"):
            offline_replay_v1.offline_replay_campaign_v1(paths, work_dir=tmp_path / "unchecked", executed_code_head=HEAD)


def test_versioned_close_records_market_rows_outside_intake(versioned_campaign, tmp_path):
    paths, manager, clock = versioned_campaign
    # A future row can precede a later admitted row in publication order.
    deferred = market_snapshot(paths.market_db, "solana", 80, published=81, bound_cut=True)
    market_snapshot(paths.market_db, "robinhood", 25, published=26, bound_cut=True)
    clock[0] = market_time(30)
    manager._pipeline_cycle()
    tail = market_snapshot(paths.market_db, "robinhood", 32, published=33, bound_cut=True)
    _request_versioned_close(manager, clock)
    final = manager._run_finalization([])
    manager._publish_close(final, [])
    assert campaign._read_json(paths.lifecycle)["state"] == "CLOSED"
    heads = final["identity_audit"]
    disposition = evidence_proof.sealed_evidence_heads_v1(heads)["producer_disposition"]["market"]
    assert campaign._read_json(paths.stop_seal)["evidence_prefix_heads"]["producer_disposition"]["market"] == disposition
    assert disposition["code"] == "NOT_ADMITTED_AT_CUT"
    assert disposition["admitted_through"] == 4 and disposition["count"] == 2
    assert [(row["position"], row["id"]) for row in disposition["rows"]] == [(3, deferred), (5, tail)]
    (paths.root / "reports/evidence-prefix.json").unlink()
    replay = offline_replay_v1.offline_replay_campaign_v1(
        paths, work_dir=tmp_path / "replay-copy", executed_code_head=HEAD,
    )
    assert replay["status"] == "MATCH" and replay["sources_unchanged"]
    assert replay["evidence_prefix_heads"]["producer_disposition"]["market"] == disposition
    final_report_path = paths.root / "reports/final-report.json"
    final_report = campaign._read_json(final_report_path)
    persisted = final_report["evidence_prefix_heads"]["producer_disposition"]["market"]
    persisted["rows"].pop()
    persisted["count"] -= 1
    campaign._atomic_json(final_report_path, final_report)
    with pytest.raises(ValueError, match="OFFLINE_REPLAY_SEALED_EVIDENCE_PREFIX_MISMATCH"):
        offline_replay_v1.offline_replay_campaign_v1(
            paths, work_dir=tmp_path / "replay-adjusted", executed_code_head=HEAD,
        )


@pytest.mark.parametrize("historical_fixture", [False, True], ids=["bounded-intake", "replay"])
def test_versioned_activity_requires_admitted_market_parent(versioned_campaign, tmp_path, monkeypatch,
                                                            historical_fixture):
    paths, manager, clock = versioned_campaign
    earlier = {}
    later = []
    for chain in campaign.CHAINS:
        bridge = manager.bridges[chain]
        bridge.policy = replace(bridge.policy, batch_per_source=1)
        earlier[chain] = market_snapshot(paths.market_db, chain, 25, swaps=80, published=26, bound_cut=True)
        later.append(market_snapshot(paths.market_db, chain, 29, swaps=120, published=30, bound_cut=True))
    clock[0] = market_time(35)
    with monkeypatch.context() as fixture:
        if historical_fixture:
            # Produce a consistent ledger and seal with the earlier admission behavior.
            parent_lookup = getattr(intake, "acquisition_history_parent_v1", None)
            if parent_lookup is not None:
                fixture.setattr(intake, "acquisition_history_parent_v1",
                                lambda db, record: {**parent_lookup(db, record), "market_id": None})
        else:
            state = manager.bridges["solana"].state
            record_source = state.record_source

            def interrupt_source(**source):
                if source["source_row_id"] == earlier["solana"]:
                    assert source["metadata"]["history_record_ids"]
                    raise RuntimeError("fixture capture interruption")
                return record_source(**source)

            with monkeypatch.context() as interrupted:
                interrupted.setattr(state, "record_source", interrupt_source)
                with pytest.raises(RuntimeError, match="fixture capture interruption"):
                    manager._pipeline_cycle()
        checkpoint = manager._pipeline_cycle()["evidence_prefix"]
        if historical_fixture:
            closing_proof = campaign_evidence_proof_v1(paths, campaign.CHAINS, close=True)
            require = evidence_proof._require
            fixture.setattr(evidence_proof, "_require", lambda condition, code: require(
                condition or code == "EVIDENCE_DECISION_MARKET_ANCESTOR", code,
            ))
            (paths.root / "reports/evidence-prefix.json").unlink()
        clock[0] = market_time(45)
        campaign._finalization_transition(paths, "STOP_REQUESTED")
        final = manager._run_finalization([])
        manager._publish_close(final, [])
    heads = evidence_proof.sealed_evidence_heads_v1(final["identity_audit"])
    assert heads["producer_disposition"]["market"]["code"] == "NOT_ADMITTED_AT_CUT"
    assert [row["id"] for row in heads["producer_disposition"]["market"]["rows"]] == later
    for chain in campaign.CHAINS:
        with closing(sqlite3.connect(paths.runtime_root(chain) / "ledger/shadow-decisions.sqlite3")) as db:
            sources = [
                json.loads(data)["provenance"]["evidence_manifest"]["materialization"]["sources"]
                for (data,) in db.execute("SELECT content_json FROM shadow_decision_ledger_v1 ORDER BY sequence")
            ]
        with closing(sqlite3.connect(paths.intake_root(chain) / "source-history.sqlite3")) as db:
            counts = {
                record_id: json.loads(data)["data"]["buy_count_24h"]
                for record_id, data in db.execute(
                    "SELECT record_id,payload_json FROM signal_source_history_v1 WHERE component='activity'",
                )
            }
        selected = [source["activity"] for source in sources]
        activity = [counts[row["source_record_id"]] for row in selected if row["status"] == "CONNECTED"]
        assert 80 in activity and (120 in activity) == historical_fixture, (chain, activity)
        assert all(source[component]["source"]["source_identity"] not in later
                   for source in sources for component in ("market", "liquidity")
                   if source[component]["status"] == "CONNECTED")
        print(f"{chain} activity values selected by ledger decisions {activity}")
    replay_args = {"work_dir": tmp_path / "replayed", "executed_code_head": HEAD}
    if historical_fixture:
        with pytest.raises(ValueError, match="EVIDENCE_PREFIX_UNCERTIFIED.*EVIDENCE_DECISION_MARKET_ANCESTOR"):
            offline_replay_v1.offline_replay_campaign_v1(paths, **replay_args)
        for proof in (checkpoint, closing_proof):
            assert proof["status"] == "MISMATCH"
            for chain in campaign.CHAINS:
                assert proof["streams"][f"{chain}.intake"]["cursor"]["failure"]["code"] == (
                    "EVIDENCE_DECISION_MARKET_ANCESTOR"
                )
        cold = campaign_evidence_proof_v1(paths, campaign.CHAINS, full=True, close=True)
        for chain in campaign.CHAINS:
            assert cold["streams"][f"{chain}.ledger"]["cursor"]["failure"]["code"] == (
                "EVIDENCE_DECISION_MARKET_ANCESTOR"
            )
    else:
        assert offline_replay_v1.offline_replay_campaign_v1(paths, **replay_args)["status"] == "MATCH"


def test_versioned_graph_intake_yields_inside_a_batch_and_resumes(versioned_campaign, monkeypatch):
    paths, _, clock = versioned_campaign
    market_snapshot(paths.market_db, "solana", 21, published=22, bound_cut=True)
    clock[0] = market_time(25)
    intake_page = EvidenceJournalV1.intake_page
    verify = EvidenceJournalV1.verify
    work_ms = 0
    active = False
    first_batch = None

    def receive(owner, source, *args, **kwargs):
        nonlocal active, first_batch
        active = first_batch is None and source.stream == MARKET_STREAM
        try:
            result = intake_page(owner, source, *args, **kwargs)
            if active:
                first_batch = result
            return result
        finally:
            active = False

    def verify_row(owner, row, journals):
        nonlocal work_ms
        if active and owner.stream == MARKET_STREAM:
            work_ms += 2
        return verify(owner, row, journals)

    bridges = {chain: paths.intake_root(chain) / "bridge-state.sqlite3" for chain in campaign.CHAINS}
    args = (paths.feature_root / "feature-evidence.sqlite3", paths.market_db, bridges, lambda: clock[0])
    with monkeypatch.context() as timing:
        timing.setattr(EvidenceJournalV1, "intake_page", receive)
        timing.setattr(EvidenceJournalV1, "verify", verify_row)
        pending = evidence_comparison.compare_campaign_v1(
            *args, strict=True, minimum_free_disk_bytes=0, should_yield=lambda: work_ms >= 20,
        )
    assert work_ms == 20 and first_batch["rows"] == 10 and first_batch["remaining"] > 0
    assert all(bridge["status"] == "PENDING" for bridge in pending["bridge"].values())
    reserved_at = canonical_utc(clock[0])
    clock[0] = market_time(26)
    finished = evidence_comparison.compare_campaign_v1(*args, strict=True, minimum_free_disk_bytes=0)
    assert all(bridge["status"] == "MATCH" for bridge in finished["bridge"].values())
    stream = EvidenceStreamV1("bridge", "solana-mainnet")
    with open_comparison_journal_v1(bridges["solana"], stream, readonly=True, strict=True) as owner:
        assert owner.state("reservation") is None
        assert owner.at(owner.head().sequence).payload()["intake"]["at_utc"] == reserved_at
    print(f"Committed {first_batch['rows']} rows in {work_ms} ms of fixture work, "
          f"then resumed with {first_batch['remaining']} market rows remaining")


@pytest.mark.parametrize("versioned_campaign,components", [
    ("rpc", ("holder", "developer", "security")),
    ("profile", ("holder", "developer", "security")),
    ("optional", ("holder", "developer", "lineage", "activity", "migration")),
], indirect=["versioned_campaign"])
def test_versioned_finals_reuse_bound_history(versioned_campaign, components):
    paths, manager, clock = versioned_campaign

    def bindings(seconds):
        with closing(sqlite3.connect(paths.feature_root / "feature-evidence.sqlite3")) as db:
            rows = db.execute(
                """SELECT s.component_name,b.record_id,s.payload_json
                   FROM feature_evidence_snapshot_v1 s
                   JOIN feature_evidence_history_binding_v1 b USING(snapshot_id)
                   WHERE s.chain='solana' AND s.evaluated_at_utc=?""", (canonical_utc(market_time(seconds)),),
            )
            return {component: (record_id, json.loads(payload)) for component, record_id, payload in rows}

    def verify_reuse(original, reused, names):
        for component in names:
            record_id, payload = reused[component]
            assert record_id == original[component][0], component
            assert payload["observed_at_utc"] == original[component][1]["observed_at_utc"], component
            refs = [ref for ref in payload["raw_evidence_references"] if ref.startswith(LEGACY_HISTORY_REFERENCE)]
            assert refs == [LEGACY_HISTORY_REFERENCE + record_id], component

    market_snapshot(paths.market_db, "solana", 21, published=22, bound_cut=True)
    clock[0] = market_time(25)
    proof = manager._pipeline_cycle()["evidence_prefix"]
    assert proof["status"] == "MATCH", proof["streams"]["feature"]
    original, reused = bindings(10), bindings(25)
    verify_reuse(original, reused, components)
    if "migration" in components:
        # Cached GMGN fields do not supplement subsequent local wallet reads.
        assert reused["wallet"][1]["source"] == "canonical_wallet_events_at_t"
        market_snapshot(paths.market_db, "solana", 31, published=32, bound_cut=True)
        clock[0] = market_time(35)
        proof = manager._pipeline_cycle()["evidence_prefix"]
        assert proof["status"] == "MATCH", proof
        verify_reuse(reused, bindings(35), ("wallet",))


def test_versioned_proof_catches_up_at_two_snapshots_per_second(versioned_campaign, monkeypatch):
    paths, manager, clock = versioned_campaign

    def graph_backlog(proof):
        return sum(
            result["remaining"]
            for bridge in proof["graph"]["bridge"].values()
            for result in (*bridge["intake"].values(), *bridge["proofs"].values())
        )

    backlog = []
    elapsed = []
    for cycle_start in (21, 27, 33):
        for offset in range(12):
            chain = campaign.CHAINS[offset % 2]
            stamp = cycle_start + offset / 2
            market_snapshot(paths.market_db, chain, stamp, published=stamp + 0.1, bound_cut=True)
        clock[0] = market_time(cycle_start + 6)
        started = time.monotonic()
        proof = manager._pipeline_cycle()["evidence_prefix"]
        elapsed.append(time.monotonic() - started)
        backlog.append(graph_backlog(proof))
    assert max(backlog) <= 64, backlog

    # Leave a short checkpoint's unfinished pages for the next pass.
    for offset in range(12):
        stamp = 39 + offset / 2
        market_snapshot(paths.market_db, campaign.CHAINS[offset % 2], stamp, published=stamp + 0.1, bound_cut=True)
    clock[0] = market_time(45)
    with monkeypatch.context() as limits:
        limits.setattr(evidence_comparison, "STRICT_GRAPH_PAGES", 2)
        limits.setattr(evidence_comparison, "STRICT_INTAKE_ROWS", 32)
        partial = manager._pipeline_cycle()["evidence_prefix"]
    pending = graph_backlog(partial)
    assert partial["status"] == "PENDING" and 0 < pending <= 1500

    clock[0] = market_time(46)
    final = manager._pipeline_cycle()["evidence_prefix"]
    assert final["status"] == "MATCH", final
    assert final["streams"]["market"]["cursor"]["position"] == 50 and graph_backlog(final) == 0
    print(f"36 snapshots over 18 simulated seconds, graph backlog {backlog}, "
          f"cycle wall seconds {[round(value, 3) for value in elapsed]}, "
          f"graph backlog after a short checkpoint {pending} to {graph_backlog(final)}")


def test_versioned_campaign_reuses_warm_proof_with_matching_code(versioned_campaign, monkeypatch):
    paths, _, _ = versioned_campaign
    proof_path = paths.root / "reports/evidence-prefix.json"
    previous = campaign._read_json(proof_path)
    monkeypatch.setattr(campaign, "_git_head", lambda: "b" * 40)
    with pytest.raises(ValueError, match="EVIDENCE_PROVENANCE_CODE_HEAD_MISMATCH"):
        campaign.ProspectiveCalibrationCampaignV1(paths)
    assert campaign._read_json(proof_path) == previous

    monkeypatch.setattr(campaign, "_git_head", lambda: HEAD)
    resumed = campaign.ProspectiveCalibrationCampaignV1(paths)
    warm = campaign._strict_identity_checkpoint(resumed.paths)
    assert warm["status"] == "MATCH"
    assert warm["graph_heads"] == previous["graph_heads"]
    assert all(stream["rows"] == 0 for stream in warm["streams"].values())


def test_versioned_campaign_checkpoints_closes_and_replays(versioned_closed_campaign, tmp_path, monkeypatch):
    paths = versioned_closed_campaign
    scratch = tmp_path / "copied"
    shutil.copytree(paths.repository_root / "data/shadow", scratch / "data/shadow")
    copied = campaign.CampaignPathsV1.create(paths.campaign_id, scratch)
    journals = evidence_proof.graph_artifacts_v1(copied, campaign.CHAINS)
    with closing(sqlite3.connect(journals[0])) as db:
        assert db.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal"

    def file_mtimes():
        return {file: file.stat().st_mtime_ns for file in scratch.rglob("*") if file.is_file()}

    before = file_mtimes()
    assert all(file.suffix not in {".sqlite3-wal", ".sqlite3-shm", ".sqlite3-journal"} for file in before)
    connect = sqlite3.connect
    source_opens = set()

    def checked_connect(database, *args, **kwargs):
        name = os.fspath(database)
        if name != ":memory:":
            is_uri = name.startswith("file:") and kwargs.get("uri")
            uri = urlsplit(name) if is_uri else None
            path = Path(url2pathname(uri.path) if uri else name).resolve()
            if path.is_relative_to(scratch):
                source_opens.add(path)
                assert uri and parse_qs(uri.query) == {"mode": ["ro"], "immutable": ["1"]}, name
        return connect(database, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(sqlite3, "connect", checked_connect)
        report = offline_replay_v1.offline_replay_campaign_v1(
            copied, work_dir=tmp_path / "replayed", executed_code_head=HEAD,
        )
    assert copied.market_db in source_opens
    assert not (copied.root / campaign.certification.manifest.PUBLICATION).exists()
    assert not (copied.readiness_root / "offline-replay.json").exists()
    assert "independent_replay" not in campaign.campaign_status_v1(copied)
    assert file_mtimes() == before
    assert report["status"] == "MATCH" and report["sources_unchanged"] and report["code_head_match"], report
    final = campaign._read_json(copied.root / "reports/final-report.json")
    assert report["evidence_prefix_heads"] == final["evidence_prefix_heads"]
    for chain, count in (("solana", 6), ("robinhood", 3)):
        assert report["chains"][chain]["actual_count"] == report["chains"][chain]["expected_count"] == count
        assert report["chains"][chain]["status"] == "MATCH"
        with closing(sqlite3.connect(copied.runtime_root(chain) / "ledger/shadow-decisions.sqlite3")) as db:
            content = json.loads(db.execute("SELECT content_json FROM shadow_decision_ledger_v1 WHERE sequence=1").fetchone()[0])
        sources = content["provenance"]["evidence_manifest"]["materialization"]["sources"]
        assert any(row["status"] == "MISSING" for row in sources.values())


def test_versioned_offline_prefix_checks_persisted_inputs(versioned_closed_campaign, tmp_path):
    paths = versioned_closed_campaign
    proof_path = paths.root / "reports/evidence-prefix.json"
    warm = campaign._read_json(proof_path)
    assert warm["status"] == "MATCH"
    history = paths.intake_root("solana") / "source-history.sqlite3"
    ledger = paths.runtime_root("solana") / "ledger/shadow-decisions.sqlite3"
    state = paths.runtime_root("solana") / "state/runtime.sqlite3"
    bridge = paths.intake_root("solana") / "bridge-state.sqlite3"
    feature = paths.feature_root / "feature-evidence.sqlite3"
    cases = (
        (paths.market_db, "market", "MARKET_SOURCE_TIME",
         "UPDATE shadow_v1_observations SET ingested_at_utc='2030-01-01T00:00:00.000000Z' WHERE rowid=1"),
        (paths.market_db, "market", "MARKET_SOURCE_MISSING",
         "DELETE FROM shadow_v1_feature_values WHERE observation_id=(SELECT observation_id "
         "FROM shadow_v1_observations WHERE rowid=1) AND canonical_name='price_usd'"),
        (paths.market_db, "market", "MARKET_SOURCE_FIELD_DIGEST",
         "UPDATE fused_v1_snapshots SET snapshot_json=json_set(snapshot_json,'$.features.price_usd.source_digest',"
         "printf('%064x',1)) WHERE rowid=1"),
        (paths.market_db, "market", "MARKET_SOURCE_RAW_DIGEST",
         "UPDATE shadow_v1_raw_evidence SET canonical_raw_json='{}' WHERE raw_hash ="
         "(SELECT raw_hash FROM shadow_v1_observations WHERE rowid=1)"),
        (history, "solana.history", "EVIDENCE_HISTORY_PAYLOAD",
         "DROP TRIGGER ssh_no_update; UPDATE signal_source_history_v1 SET payload_json='{}' WHERE rowid=1"),
        (ledger, "solana.ledger", "EVIDENCE_LEDGER_BYTES",
         "DROP TRIGGER sdl_no_update; UPDATE shadow_decision_ledger_v1 SET content_json=json_set(content_json,"
         "'$.provenance.evidence_manifest.history_cut',999) WHERE sequence=1"),
        (state, "solana.runtime", "EVIDENCE_RUNTIME_STATE",
         "UPDATE shadow_decision_runtime_item_v1 SET state='UNRECOGNIZED' WHERE rowid=1"),
        (bridge, "solana.processed", "EVIDENCE_SOURCE_READ_CUT",
         "DELETE FROM decision_intake_source_read_v1 WHERE source_name='FUSED_SNAPSHOTS'"),
        (feature, "feature", "EVIDENCE_FINAL_HISTORY_BINDING",
         "UPDATE feature_evidence_history_binding_v1 SET snapshot_position=snapshot_position+100"),
    )
    for index, (path, stream, code, change) in enumerate(cases):
        original = path.read_bytes()
        try:
            with closing(sqlite3.connect(path)) as db, db:
                db.executescript(change)
            cold = campaign_evidence_proof_v1(paths, campaign.CHAINS, full=True)
            failed = cold["streams"][stream]["cursor"]["failure"]
            assert cold["status"] == "MISMATCH" and failed["id"] and failed["code"] == code, cold
            with pytest.raises(ValueError, match="EVIDENCE_PREFIX_UNCERTIFIED"):
                offline_replay_v1.offline_replay_campaign_v1(
                    paths, work_dir=tmp_path / f"check-{index}", executed_code_head=HEAD,
                )
        finally:
            path.write_bytes(original)

    with pytest.raises(ValueError, match="OFFLINE_REPLAY_EVIDENCE_CODE_HEAD_MISMATCH"):
        offline_replay_v1.offline_replay_campaign_v1(
            paths, work_dir=tmp_path / "other-code", executed_code_head="b" * 40, allow_code_mismatch=True,
        )


def test_versioned_close_is_blocked_by_a_changed_warm_head(versioned_campaign):
    paths, manager, clock = versioned_campaign
    history = paths.intake_root("solana") / "source-history.sqlite3"
    with closing(sqlite3.connect(history)) as db, db:
        db.executescript(
            "DROP TRIGGER ssh_no_update;"
            "UPDATE signal_source_history_v1 SET payload_json='{}' "
            "WHERE rowid=(SELECT max(rowid) FROM signal_source_history_v1)"
        )
    clock[0] = market_time(45)
    campaign._finalization_transition(paths, "STOP_REQUESTED")
    with pytest.raises(RuntimeError, match="FINAL_DRAIN_NO_PROGRESS"):
        manager._run_finalization([])
    assert campaign._read_json(paths.lifecycle)["state"] != "CLOSED"
    proof = campaign._read_json(paths.root / "reports/evidence-prefix.json")
    failure = proof["streams"]["solana.history"]["cursor"]["failure"]
    assert proof["status"] == "MISMATCH" and failure["id"] and failure["code"] == "EVIDENCE_HEAD_MISMATCH"


def test_offline_replay_refuses_a_campaign_that_is_not_closed(tmp_path):
    paths = _closed_campaign(tmp_path / "repo", close=False)
    with pytest.raises(ValueError, match="not CLOSED"):
        offline_replay_v1.offline_replay_campaign_v1(paths, work_dir=tmp_path / "work", chains=("solana",), config_factory=_factory, executed_code_head=HEAD)
    assert not (tmp_path / "work").exists()


def test_offline_replay_refuses_work_dir_under_source_data(tmp_path):
    paths = _closed_campaign(tmp_path / "repo")
    work_dir = paths.market_root / "replay"
    with pytest.raises(ValueError, match="OFFLINE_REPLAY_WORK_DIR_INSIDE_SOURCE_DATA"):
        offline_replay_v1.offline_replay_campaign_v1(paths, work_dir=work_dir, executed_code_head=HEAD)
    assert not work_dir.exists()


def test_offline_replay_reports_a_chain_error_without_crashing(tmp_path):
    paths = _closed_campaign(tmp_path / "repo")
    report = offline_replay_v1.offline_replay_campaign_v1(
        paths, work_dir=tmp_path / "work", chains=("solana", "robinhood"), config_factory=_factory, executed_code_head=HEAD,
    )
    assert report["chains"]["robinhood"]["status"] == "ERROR"
    assert report["status"] == "ERROR"


def test_offline_replay_refuses_other_code_unless_allowed(tmp_path):
    paths = _closed_campaign(tmp_path / "repo")
    with pytest.raises(ValueError, match="worktree"):
        offline_replay_v1.offline_replay_campaign_v1(
            paths, work_dir=tmp_path / "refused", chains=("solana",), config_factory=_factory,
            executed_code_head="f" * 40,
        )
    assert not (tmp_path / "refused").exists()
    report = offline_replay_v1.offline_replay_campaign_v1(
        paths, work_dir=tmp_path / "allowed", chains=("solana",), config_factory=_factory,
        executed_code_head="f" * 40, allow_code_mismatch=True,
    )
    assert report["code_head"] == HEAD and report["executed_code_head"] == "f" * 40
    assert report["code_head_match"] is False


def test_executed_code_head_is_the_imported_checkout():
    head = offline_replay_v1.executed_code_head_v1()
    assert head is None or len(head) == 40


# --- real risk-context provider path (no config_factory stub) ---------------

_BRIDGE_DDL = """CREATE TABLE decision_intake_risk_context_v1(
    context_id TEXT PRIMARY KEY, trigger_id TEXT NOT NULL UNIQUE, chain TEXT NOT NULL,
    network TEXT NOT NULL, token_address TEXT NOT NULL, available_at_utc TEXT NOT NULL,
    complete INTEGER NOT NULL, missing_fields_json TEXT NOT NULL, payload_json TEXT)"""


def _real_provider_campaign(tmp_path, *, with_bridge_state):
    """Closed campaign whose decisions came from the real JSON risk-context provider."""
    policy = CampaignPolicyV1(duration_seconds=3600, checkpoint_interval_seconds=300)
    paths = create_campaign_v1("campaign-1", policy, repository_root=tmp_path, code_head=HEAD, created_at_utc=T1)
    intake = paths.intake_root("solana")
    intake.mkdir(parents=True, exist_ok=True)
    triggers = (
        _trigger(TOKEN_A, order=1, at=T1, identity="a-1"),
        _trigger(TOKEN_B, order=1, at=T1, identity="b-1"),
        _trigger(TOKEN_A, order=2, at=T2, identity="a-2"),
    )
    known = {"system": {"execution_enabled": False}}
    rows = [{
        "context_id": f"{index:064x}", "trigger_id": trigger.trigger_id, "chain": trigger.chain,
        "network": trigger.network, "token_address": trigger.token_address,
        "available_at_utc": trigger.evaluated_at_utc, "missing_fields": ["portfolio"],
        "known_fields": known,
    } for index, trigger in enumerate(triggers, 1)]
    (intake / "risk-contexts.json").write_text(json.dumps({
        "schema_version": "m3m3-shadow-decision-risk-contexts/v1",
        "records": [], "incomplete_records": rows,
    }), encoding="utf-8")
    if with_bridge_state:
        connection = sqlite3.connect(intake / "bridge-state.sqlite3")
        try:
            connection.execute(_BRIDGE_DDL)
            connection.executemany(
                "INSERT INTO decision_intake_risk_context_v1 VALUES(?,?,?,?,?,?,0,?,?)",
                [(row["context_id"], row["trigger_id"], row["chain"], row["network"],
                  row["token_address"], row["available_at_utc"], '["portfolio"]',
                  json.dumps({"known_fields": known, "provenance": {}}))
                 for row in rows],
            )
            connection.commit()
            connection.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        finally:
            connection.close()
    with SignalSourceHistoryStoreV1(intake / "source-history.sqlite3") as history:
        _populate(history, TOKEN_A)
        _populate(history, TOKEN_B)
        provider = _JsonRiskContextProviderV1(intake / "risk-contexts.json")
        with _strict_runtime(paths.runtime_root("solana"), history, provider=provider) as runtime:
            for trigger in triggers:
                runtime.admit(trigger)
            _close_runtime_frontier(runtime, triggers)
            for _ in range(4):
                if runtime.process_cycle(now_utc=T3)["pending"] == 0:
                    break
    _transition(paths, "CLOSED")
    return paths


def _real_factory(created):
    def factory(history_db, risk_contexts):
        provider = _JsonRiskContextProviderV1(risk_contexts)
        created.append(provider)
        return _config(SignalSourceHistoryReaderV1(history_db), provider=provider)
    return factory


def _offline(paths, work, monkeypatch):
    created, json_reads = [], []
    real_read_text = Path.read_text

    def counting_read_text(self, *args, **kwargs):
        if self.name == "risk-contexts.json":
            json_reads.append(self)
        return real_read_text(self, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", counting_read_text)
    report = offline_replay_v1.offline_replay_campaign_v1(
        paths, work_dir=work, chains=("solana",), config_factory=_real_factory(created),
        executed_code_head=HEAD,
    )
    monkeypatch.undo()
    return report, created, json_reads


def test_offline_replay_copies_bridge_state_and_reads_risk_contexts_through_sqlite(tmp_path, monkeypatch):
    paths = _real_provider_campaign(tmp_path / "repo", with_bridge_state=True)
    intake = paths.intake_root("solana")
    before = offline_replay_v1._digest_tree(intake)
    assert "bridge-state.sqlite3" in before
    report, created, json_reads = _offline(paths, tmp_path / "work", monkeypatch)
    chain = report["chains"]["solana"]
    assert report["status"] == "MATCH" and report["sources_unchanged"] is True
    assert chain["status"] == "MATCH" and chain["expected_count"] == chain["actual_count"] == 3
    copied = tmp_path / "work/solana/inputs"
    assert (copied / "bridge-state.sqlite3").is_file()
    assert (copied / "bridge-state.sqlite3").read_bytes() == (intake / "bridge-state.sqlite3").read_bytes()
    assert created and all(provider.durable_state.is_file() for provider in created)
    assert chain["risk_context_source"] == "bridge-state.sqlite3"
    assert json_reads == []  # the JSON is never re-parsed per decision
    assert offline_replay_v1._digest_tree(intake) == before  # campaign dir untouched


def test_offline_replay_without_bridge_state_keeps_the_json_fallback(tmp_path, monkeypatch):
    paths = _real_provider_campaign(tmp_path / "repo", with_bridge_state=False)
    report, created, json_reads = _offline(paths, tmp_path / "work", monkeypatch)
    chain = report["chains"]["solana"]
    assert report["status"] == "MATCH" and report["sources_unchanged"] is True
    assert not (tmp_path / "work/solana/inputs/bridge-state.sqlite3").exists()
    assert chain["risk_context_source"] == "risk-contexts.json"
    assert json_reads  # legacy campaigns still replay through the JSON
    assert not (paths.intake_root("solana") / "bridge-state.sqlite3").exists()


def test_frozen_legacy_codec_and_history_hashes(tmp_path):
    # Captured by running the legacy writer at both 1135d56 and 247cda0.
    payload = [{"units": 1.0, "rows": [2, 1]}, {"units": None, "rows": [1, 2]}]
    encoded = encode_signal_source_payload_v1("migration", payload)
    wire = (
        b'{"codec_version":"m3m3-signal-source-payload-codec/v1","data":'
        b'[{"rows":[1,2],"units":null},{"rows":[2,1],"units":1.0}],"payload_type":"CapitalMigrationResult[]"}'
    )
    encoded_digest = "bbb86787cf3e3c6afdc61204db2dd9aed09b80e8a604f22f85150885542b150c"
    assert canonical_json(encoded).encode("utf-8") == wire
    assert canonical_digest(encoded) == encoded_digest
    assert canonical_source_digest(payload) == "03f40ae7d1ddc140b428c491a7fc6a430f7a53f282c46d15607bcf872747f5a5"
    assert decode_signal_source_payload_v1("migration", json.loads(wire)) == tuple(reversed(payload))
    db = tmp_path / "legacy.sqlite3"
    with SignalSourceHistoryStoreV1(db) as history:
        record_id = history.append(
            component="migration", chain="solana", network="mainnet", token_address="MintAbC",
            observed_at_utc="2026-01-01T00:00:00Z", persisted_at_utc="2026-01-01T00:00:01Z",
            source_name="fixture", source_version="v1", source_identity="migration:1", payload=encoded,
        )
    assert record_id == "e31c3dfe826be1fc129a52bf82a4fd4b41f6cc15130176258f93e6532261a1ba"
    with closing(sqlite3.connect(db)) as connection:
        digest, raw = connection.execute(
            "SELECT source_digest, CAST(payload_json AS BLOB) FROM signal_source_history_v1 WHERE record_id=?",
            (record_id,),
        ).fetchone()
    assert (digest, raw) == (encoded_digest, wire)


def _legacy_ledger_row_bytes(runtime_root):
    with closing(sqlite3.connect(runtime_root / "ledger/shadow-decisions.sqlite3")) as connection:
        rows = connection.execute("SELECT * FROM shadow_decision_ledger_v1 ORDER BY sequence").fetchall()
    # Include every column and preserve the raw content_json text.
    return tuple(json.dumps(row, ensure_ascii=True, separators=(",", ":")).encode("utf-8") for row in rows)


def test_bridge_state_and_json_fallback_replays_have_identical_digests(tmp_path, monkeypatch):
    with_bridge = _real_provider_campaign(tmp_path / "a", with_bridge_state=True)
    without = _real_provider_campaign(tmp_path / "b", with_bridge_state=False)
    one, _, _ = _offline(with_bridge, tmp_path / "work-a", monkeypatch)
    two, _, _ = _offline(without, tmp_path / "work-b", monkeypatch)
    ignored = {"wall_seconds", "risk_context_source", "replay_root", "performance"}
    first, second = ({k: v for k, v in r["chains"]["solana"].items() if k not in ignored} for r in (one, two))
    assert first == second and first["status"] == "MATCH"
    assert first["expected_count"] == first["actual_count"] == 3
    assert first["head_entry_hash"] == "98010bf208cab4fc2708c13c300f0f4143255d5ee58b19a19e2bc78e9f257743"
    assert all(report["status"] == "MATCH" and report["sources_unchanged"] and report["code_head_match"]
               for report in (one, two))
    assert all("evidence_provenance_version" not in json.loads(paths.contract.read_bytes())
               for paths in (with_bridge, without))
    original = _legacy_ledger_row_bytes(with_bridge.runtime_root("solana"))
    replayed = _legacy_ledger_row_bytes(tmp_path / "work-a/solana/replay")
    assert original == _legacy_ledger_row_bytes(without.runtime_root("solana"))
    assert replayed == _legacy_ledger_row_bytes(tmp_path / "work-b/solana/replay")
    # Both baseline checkouts produced these exact rows for each equivalent store.
    assert tuple(sha256(row).hexdigest() for row in original) == (
        "3edb04cd3064778faa54fd2c7f14bbf77a23573e9ed034f68405db87c39ab6c7",
        "2f7f28718c931862091b30b81a9271fb0c6d75f76a5688078a8860259c1992de",
        "794a134c5c2a5f3b92b3416c01b8348a2abd870f4acfda6c932a8ae11f077dbc",
    )
    assert tuple(sha256(row).hexdigest() for row in replayed) == (
        "ec6ea8ef7fe1a4f319e4ee3fb9414703410104e8e1221b61ce9d54f95bf8ae40",
        "a579dd108a1a22b431dfe99b682ca36cda703665578642cdb5b221277399942f",
        "66640835e26ae2dd4abe8f6b23a338980129c62de78b23a684cf6b2b267ca70a",
    )


@pytest.mark.parametrize("versioned_campaign", ["certified"], indirect=True)
@pytest.mark.parametrize("failure", [None, "exception", "timeout", "incomplete", "missing", "coverage", "restart", "temporal"])
def test_certification_is_independent_of_operational_close(versioned_campaign, failure, tmp_path, monkeypatch):
    paths, manager, clock = versioned_campaign
    pending = campaign.campaign_checkpoint_readiness_blockers_v1(paths)
    assert "CLOSE_CERTIFICATION_PENDING" in pending
    assert campaign._read_json(paths.lifecycle)["state"] == "RUNNING"
    assert campaign.campaign_status_v1(paths)["certification_verdict"] == "PENDING"
    running = campaign._read_json(paths.readiness_root / "campaign-readiness.json")
    assert running["verdict"] == "NOT_READY" and campaign.certification.PENDING in running["blockers"]
    _request_versioned_close(manager, clock)
    if failure in ("exception", "timeout"):
        def fail(*args, **kwargs):
            raise (TimeoutError if failure == "timeout" else RuntimeError)("audit failed")
        monkeypatch.setattr(campaign, "sample_evidence", fail)
    elif failure in ("incomplete", "missing", "restart"):
        monkeypatch.setattr(campaign, "sample_evidence",
                            lambda *a, **k: None if failure == "missing" else {"status": "INCOMPLETE"})
    elif failure == "coverage":
        monkeypatch.setattr(campaign, "read_coverage_metrics", lambda *a, **k: {"status": "ERROR"})
    elif failure == "temporal":
        audit = campaign._temporal_audit

        def missing_status(*args, **kwargs):
            result = audit(*args, **kwargs)
            result.pop("status")
            return result

        monkeypatch.setattr(campaign, "_temporal_audit", missing_status)
    if failure == "restart":
        pid = manager.market_process.pid
        campaign._atomic_json(paths.manager_pid, {
            "campaign_id": paths.campaign_id, "pid": pid, "process_create_time": manager._market_launch_time,
        })
        campaign._transition(paths, "STOPPING", manager_pid=pid)
        manager._close_pipeline(clean=False)
        reopened = campaign.ProspectiveCalibrationCampaignV1(paths)
        write = campaign._atomic_json
        failed_writes = []

        def lose_attempt(path, value):
            if path.name == "retry.json" and value.get("status") == "COMPLETE":
                failed_writes.append(path)
                raise OSError("attempt write failed after close")
            write(path, value)

        monkeypatch.setattr(campaign, "_atomic_json", lose_attempt)
        assert reopened.resume_close() == 2
        assert failed_writes and not (paths.root / "reports/finalization-failure.json").exists()
        # A failed COMPLETE write must leave the charged attempt untouched.
        assert campaign._read_json(failed_writes[0])["status"] == "RUNNING"
        assert campaign._read_json(paths.manager_pid)["exit"]["exit_code"] == 2
    else:
        final = manager._run_finalization([])
        manager._publish_close(final, [])
    lifecycle = campaign._read_json(paths.lifecycle)
    report = campaign._read_json(paths.root / "reports/final-report.json")
    cert = report["certification"]
    assert lifecycle["state"] == "CLOSED" and not campaign.campaign_status_v1(paths)["live"]
    assert lifecycle["certification"] == cert == campaign._read_json(paths.finalization)["certification"]
    assert cert["cutoff_utc"] == report["cutoff_utc"] and cert["code_head"] == HEAD
    assert cert["stop_seal_digest"] == report["stop_seal_digest"]
    blockers = campaign.campaign_checkpoint_readiness_blockers_v1(paths)
    if failure:
        assert cert["verdict"] == "FAIL" and "CLOSE_CERTIFICATION_FAILED" in blockers
        name = {"coverage": "reference_coverage", "temporal": "temporal"}.get(failure, "discard_sample")
        proof = cert["proofs"][name]
        assert proof["status"] == "FAIL" and proof["cause"]
        if failure in ("exception", "timeout"):
            assert "audit failed" in proof["cause"]
        if failure == "temporal":
            replay = offline_replay_v1.offline_replay_campaign_v1(
                paths, work_dir=tmp_path / "uncertified", executed_code_head=HEAD,
            )
            assert replay["campaign_state"] == "CLOSED" and replay["sources_unchanged"]
            assert all(row["status"] == "MATCH" for row in replay["chains"].values())
            assert replay["status"] == replay["certification"]["status"] == "ERROR"
            assert campaign.certification.FAILED in replay["certification"]["error"]
        readiness = campaign._read_json(paths.readiness_root / "campaign-readiness.json")
        assert readiness["verdict"] == "NOT_READY" and "CLOSE_CERTIFICATION_FAILED" in readiness["blockers"]
        from m3m3.campaign.campaign_reassessment_v2 import reassess_campaign_v2

        with pytest.raises(ValueError, match="CLOSE_CERTIFICATION_FAILED"):
            reassess_campaign_v2(paths, build_dataset=lambda *a, **k: pytest.fail("uncertified dataset"))
        return
    assert cert["verdict"] == "PASS", cert
    for changes, failed in (
        ({"temporal_status": "INCOMPLETE"}, "temporal"),
        ({"identity_status": "ERROR"}, "identity"),
        ({"candidate_register": None}, "candidate_register"),
        ({"discard_sample": {**report["discard_sample"], "cutoff_utc": None}}, "discard_sample"),
        ({"reference_scheduler": {"status": "INCOMPLETE"}}, "reference_scheduler"),
        ({"replay_status": "TIMED_OUT"}, "replay"),
    ):
        result = campaign.certification.evaluate(paths.root, manager.contract, {**report, **changes}, manager.chains)
        assert result["verdict"] == "FAIL" and result["proofs"][failed]["status"] == "FAIL"
    assert not any(b.startswith("CLOSE_CERTIFICATION") for b in blockers)
    replay = offline_replay_v1.offline_replay_campaign_v1(paths, work_dir=tmp_path / "replay", executed_code_head=HEAD)
    assert replay["status"] == "MATCH" and replay["certification"]["status"] == "MATCH", replay
    # Rebind the tampered coverage to otherwise consistent receipts. Only an
    # independent computation from the immutable stores can detect this change.
    coverage_path = paths.root / "reports/reference-coverage.json"
    changed = campaign._read_json(coverage_path)
    changed["liquidity_lookup_budget"]["price_requests"] += 1
    changed["liquidity_lookup_budget"]["total_requests_reserved"] += 1
    campaign._atomic_json(coverage_path, changed)
    report["reference_coverage_digest"] = canonical_digest(changed)
    manifest = campaign.certification.manifest
    campaign._atomic_json(paths.root / manifest.MANIFEST, manifest.capture(paths.root))
    receipt = campaign.certification.evaluate(paths.root, manager.contract, report, manager.chains)
    assert receipt["verdict"] == "PASS"
    for path, data in ((paths.lifecycle, lifecycle), (paths.finalization, campaign._read_json(paths.finalization)),
                       (paths.root / "reports/final-report.json", report)):
        campaign._atomic_json(path, {**data, "certification": receipt})
    campaign._atomic_json(paths.root / manifest.PUBLICATION, manifest.publication(paths.root, receipt))
    tampered = offline_replay_v1.offline_replay_campaign_v1(paths, work_dir=tmp_path / "tampered", executed_code_head=HEAD)
    assert tampered["status"] == "ERROR"
    assert "REFERENCE_COVERAGE_MISMATCH" in tampered["certification"]["error"]
    coverage_path.unlink()
    assert "CLOSE_CERTIFICATION_FAILED" in campaign.campaign_checkpoint_readiness_blockers_v1(paths)
    with pytest.raises(ValueError, match="CLOSE_CERTIFICATION_FAILED:CHANGED:FILE_SET"):
        offline_replay_v1.offline_replay_campaign_v1(paths, work_dir=tmp_path / "damaged", executed_code_head=HEAD)


def _notify_after_response_commit(reference, notified):
    record = reference._record_response

    def record_then_notify(*args):
        committed = record(*args)
        notified.set()
        return committed

    reference._record_response = record_then_notify


@pytest.mark.parametrize("versioned_campaign", ["sample-originals"], indirect=True)
def test_crafted_available_boolean_rejected_by_live_and_offline_sample_audits(versioned_campaign, tmp_path):
    from m3m3.campaign import outcome_reference_v1 as ref

    paths, manager, clock = versioned_campaign
    reference = manager.reference_outcomes
    notified = Event()
    token = selected_token(paths.campaign_id)

    def fetch(pools, *, original):
        original.body = json.dumps({"data": [{
            "type": "pool", "attributes": {"address": "fixture-pool", "base_token_price_usd": 1, "reserve_in_usd": 9},
            "relationships": {"base_token": {"data": {"id": f"solana_{token}"}}},
        }]}).encode()
        original.status = 200
        return ref.pool_marks(original.body, pools)

    _notify_after_response_commit(reference, notified)
    reference.fetch = fetch
    clock[0] = market_time(75)
    assert notified.wait(6)
    _request_versioned_close(manager, clock, seconds=100)
    manager._publish_close(manager._run_finalization([]), [])
    with closing(sqlite3.connect(reference.path)) as db, db:
        assert db.execute("SELECT price_usd FROM marks WHERE reason='AVAILABLE'").fetchall() == [(1.0,)]
        data = json.loads(db.execute("SELECT data_json FROM responses").fetchone()[0])
        data["fixture-pool"]["base_token_price_usd"] = True
        raw = json.dumps(data, sort_keys=True, separators=(",", ":"))
        db.execute("UPDATE responses SET data_json=?,digest=?", (raw, sha256(raw.encode()).hexdigest()))
    report = offline_replay_v1.offline_replay_campaign_v1(paths, work_dir=tmp_path / "replay", executed_code_head=HEAD)
    assert report["discard_sample"] == {"status": "ERROR", "error": "ValueError: DISCARD_SAMPLE_AVAILABLE_MARK_MISMATCH"}
    # Under legacy coercion the same forged mark passes the entire live audit.
    policy = manager.policy
    manager.policy = replace(policy, capture_market_originals=False)
    assert manager._audit_discard_sample(reference, {"worker_error": None})["status"] == "COMPLETE"
    manager.policy = policy
    proof = manager._audit_discard_sample(reference, {"worker_error": None})
    assert proof["reason"] == "ValueError:DISCARD_SAMPLE_AVAILABLE_MARK_MISMATCH"


@pytest.mark.parametrize("versioned_campaign", ["certified-originals"], indirect=True)
@pytest.mark.parametrize("marker_failure", [False, True], ids=["deleted", "unwritable"])
def test_certified_market_originals_close_and_offline_replay(versioned_campaign, tmp_path, monkeypatch, marker_failure):
    from io import BytesIO
    from m3m3.campaign import channel_bytes_v1 as counters, outcome_reference_v1 as ref
    from m3m3.campaign.market_originals_v1 import verify_market_originals

    paths, manager, clock = versioned_campaign
    first_done, notified = Event(), Event()
    raw = json.dumps({"data": [{
        "type": "pool", "attributes": {"address": "fixture-pool", "base_token_price_usd": "1.25",
                                        "reserve_in_usd": "42", "name": "BEARER / SOL"},
        "relationships": {"base_token": {"data": {"id": "solana_" + selected_token(paths.campaign_id)}}},
    }]}).encode()

    def opener(request, timeout):
        if not first_done.is_set():
            response = BytesIO(b"short")
            # Cover a complete omission and an interrupted read independently.
            response.status, response.headers = 200, {} if marker_failure else {"Content-Length": "50"}
            return response
        response = BytesIO(raw)
        response.status, response.headers = 200, {"Content-Type": "application/json"}
        return response

    monkeypatch.setattr(ref, "urlopen", opener)
    reference = manager.reference_outcomes
    record = reference._record_response

    def record_then_notify(*args):
        try:
            return record(*args)
        finally:
            (notified if first_done.is_set() else first_done).set()

    monkeypatch.setattr(reference, "_record_response", record_then_notify)
    reference.fetch = ref.fetch_pool_marks
    clock[0] = market_time(75)
    assert first_done.wait(6)
    clock[0] = market_time(375)
    assert notified.wait(6), reference.error
    # Simulate the alert arriving after the final checkpoint. Neither the
    # checkpoint nor a lifecycle reason should mask a broken report reader.
    marker = paths.root / campaign.ORIGINALS_REJECTION_MARKER
    stop = reference.stop

    def stop_with_alert(*args, **kwargs):
        stop(*args, **kwargs)
        if marker_failure:
            with monkeypatch.context() as patch:
                patch.setattr(Path, "touch", Mock(side_effect=OSError("marker unavailable")))
                for _ in range(5):
                    reference._observe_original(200, 1, "INCOMPLETE_MARKET_ORIGINAL")
                Path.touch.assert_called_once()
        else:
            marker.touch()

    monkeypatch.setattr(reference, "stop", stop_with_alert)
    _request_versioned_close(manager, clock, seconds=400)
    manager._publish_close(manager._run_finalization([]), [])
    final = campaign._read_json(paths.root / "reports/final-report.json")
    assert final["certification"]["verdict"] == "PASS"
    omissions = 1 if marker_failure else 0
    assert final["reference_scheduler"]["interrupted_requests"] == 1 - omissions
    assert final["originals_blockers"] == ["MARKET_ORIGINALS_SYSTEMATIC_REJECTION"]
    assert campaign._read_json(paths.root / "reports/outcome-reference.json")["originals_blockers"] == final["originals_blockers"]
    assert final["omitted_originals"] == omissions
    if marker_failure:
        assert not marker.exists()
    else:
        marker.unlink()
    blocker = campaign.ORIGINALS_REJECTED
    status = campaign.campaign_status_v1(paths)
    assert status["state"] == "CLOSED"
    assert blocker not in status["checkpoint"]["readiness"]["blockers"]
    assert blocker not in status["lifecycle"]["reason_codes"]
    assert blocker in status["reason_codes"] and blocker in status["readiness_blockers"]
    assert blocker in campaign.campaign_checkpoint_readiness_blockers_v1(paths)
    readiness = paths.readiness_root / "campaign-readiness.json"
    assert blocker in campaign._read_json(readiness)["blockers"]
    assert final["channel_bytes"]["channels"][counters.PRICE]["bytes_received"] == len(raw) + 5
    assert final["channel_bytes"]["channels"][counters.PRICE]["new_original_bytes_kept"] == len(raw)
    with closing(ref.readonly(reference.path)) as db:
        assert verify_market_originals(db) == 1 + omissions
        assert db.execute("SELECT price_usd FROM marks WHERE reason='AVAILABLE'").fetchall() == [(1.25,)]
    # Loss of unsealed counters after close cannot change independent replay.
    counters._path(paths.root / "logs", counters.PRICE).write_bytes(b"bad")
    replay = offline_replay_v1.offline_replay_campaign_v1(paths, work_dir=tmp_path / "replay", executed_code_head=HEAD)
    assert replay["status"] == replay["certification"]["status"] == "MATCH", replay
    assert replay["reference_scheduler"] == {"status": "MATCH", "evidence": final["reference_scheduler"]}
    assert replay["discard_sample"]["status"] == "MATCH" and replay["sources_unchanged"]
    assert blocker in campaign._read_json(readiness)["blockers"]


@pytest.mark.parametrize("versioned_campaign", ["certified"], indirect=True)
def test_certified_close_seals_register_before_capture_and_survives_exit(versioned_campaign, tmp_path, monkeypatch):
    paths, manager, clock = versioned_campaign
    register = paths.root / candidate_journal.REGISTER_FILENAME
    target = candidate_journal._receipt_path(register)
    marker = target.with_suffix(".pending")
    manifest = campaign.certification.manifest
    key = marker.relative_to(paths.repository_root).as_posix()
    _request_versioned_close(manager, clock)
    # The old order captured the live marker and lost it on interpreter exit.
    # The reference worker still commits here, so a strict capture would race.
    assert marker in manifest._files(paths, live=True) and marker.stat().st_size == 0
    capture = manifest.capture
    scans = []

    def observe(root, **kwargs):
        scans.append(marker.exists())
        return capture(root, **kwargs)

    monkeypatch.setattr(manifest, "capture", observe)
    manager._publish_close(manager._run_finalization([]), [])
    assert scans == [False]
    assert key not in manifest.load(paths.root)
    assert manager._candidate_register_close["dropped_writes"] == 0
    # Exercise the actual exit hook without touching other tests' writers.
    with monkeypatch.context() as patch:
        patch.setattr(candidate_journal, "_active_writers", candidate_journal._active_writers & {target})
        candidate_journal._seal_writer_receipts()
    assert campaign.campaign_status_v1(paths)["certification_verdict"] == "PASS"
    replay = offline_replay_v1.offline_replay_campaign_v1(paths, work_dir=tmp_path / "replay", executed_code_head=HEAD)
    assert replay["status"] == replay["certification"]["status"] == "MATCH"
    assert campaign.certification.verified(paths.root, manager.contract, campaign._read_json(paths.lifecycle), paths.chains)
    marker.touch()
    assert campaign.campaign_status_v1(paths)["certification_cause"] == f"CHANGED:FILE_SET:{key}"


@pytest.mark.parametrize("versioned_campaign", ["certified"], indirect=True)
@pytest.mark.parametrize("loss", ["pending", "published", "unpublished"])
def test_certified_close_rejects_register_loss(versioned_campaign, monkeypatch, loss):
    paths, manager, clock = versioned_campaign
    register = paths.root / candidate_journal.REGISTER_FILENAME
    target = candidate_journal._receipt_path(register)
    marker = target.with_suffix(".pending")
    if loss == "pending":
        marker = marker.with_name("123-interrupted.pending")
        marker.touch()
    else:
        if loss == "unpublished":
            def refuse(*args, **kwargs):
                raise OSError("receipt unavailable")

            monkeypatch.setattr(candidate_journal, "replace_with_retry", refuse)
        candidate_journal.record([object()], register)
    _request_versioned_close(manager, clock)
    manager._publish_close(manager._run_finalization([]), [])
    receipt = campaign._read_json(paths.lifecycle)["certification"]
    assert receipt["proofs"]["candidate_register"]["status"] == receipt["verdict"] == "FAIL"
    report = manager._candidate_register_close
    assert report["status"] == "INCOMPLETE"
    assert report["dropped_writes"] == (0 if loss == "pending" else 1)
    assert target.exists() == (loss == "published")
    if loss != "published":
        assert marker.exists() and report["receipt_errors"]


@pytest.mark.parametrize("versioned_campaign", ["certified"], indirect=True)
def test_certified_replay_after_moving_shadow_tree(versioned_campaign, tmp_path):
    paths, manager, clock = versioned_campaign
    _request_versioned_close(manager, clock)
    manager._publish_close(manager._run_finalization([]), [])
    from m3m3.campaign import calibration_readiness_reassessment_v2 as cli
    from m3m3.dashboard.read_model_v1 import DashboardReadModelV1

    frozen = paths.contract.read_bytes()
    moved = campaign.CampaignPathsV1.create(paths.campaign_id, tmp_path / "moved")
    moved.repository_root.mkdir()
    (tmp_path / "data").rename(moved.repository_root / "data")
    assert not paths.feature_root.exists() and moved.contract.read_bytes() == frozen
    contract = campaign._read_json(moved.contract)
    lifecycle = campaign._read_json(moved.lifecycle)
    assert campaign.certification.verified(moved.root, contract, lifecycle, moved.chains)
    model = DashboardReadModelV1(moved.repository_root, moved.campaign_id)
    readiness = moved.readiness_root / "campaign-readiness.json"
    assert campaign.certification.REPLAY_PENDING in campaign._read_json(readiness)["blockers"]
    for row in (campaign.campaign_status_v1(moved), model.status(), model.readiness()):
        assert row["certification_summary"] == "verified at close; independent replay: pending"
    assert model.status()["readiness_verdict"] == "NOT_READY"
    replay = offline_replay_v1.offline_replay_campaign_v1(
        moved, work_dir=tmp_path / "replay", executed_code_head=HEAD,
    )
    assert replay["status"] == replay["certification"]["status"] == "MATCH", replay
    assert replay["sources_unchanged"]
    assert campaign._read_json(moved.readiness_root / "offline-replay.json") == replay
    assert campaign.certification.REPLAY_PENDING not in campaign._read_json(readiness)["blockers"]
    for row in (campaign.campaign_status_v1(moved), model.status(), model.readiness()):
        assert row["certification_summary"] == "verified at close; independent replay: MATCH"
    cli._require_campaign_certification(moved.feature_root)
    # A store left at the old location cannot rescue a missing local proof.
    paths.feature_root.mkdir(parents=True)
    (moved.feature_root / "feature-evidence.sqlite3").rename(paths.feature_root / "feature-evidence.sqlite3")
    assert not campaign.certification.verified(moved.root, contract, lifecycle, moved.chains)
    for row in (campaign.campaign_status_v1(moved), model.status(), model.readiness()):
        assert row["certification_verdict"] == "FAIL"
        assert "CHANGED:FILE_SET" in row["certification_cause"]
    assert model.status()["readiness_verdict"] == "NOT_READY"
    assert campaign.certification.FAILED in model.readiness()["blockers"]


def _prepare_primary_close(versioned_campaign, monkeypatch):
    paths, manager, clock = versioned_campaign
    # The fixture has already started the pipeline with synthetic providers.
    _stopped_market(manager, clock, 45)
    campaign._atomic_json(paths.stop_request, {"requested_at_utc": clock[0]})
    for method in ("_start_market", "_wait_market_store", "_open_pipeline", "_stop_market"):
        monkeypatch.setattr(manager, method, lambda: None)
    return paths, manager


@pytest.mark.parametrize("versioned_campaign", ["certified"], indirect=True)
def test_over_reserve_closes_operationally_but_fails_certification(versioned_campaign, monkeypatch):
    paths, manager = _prepare_primary_close(versioned_campaign, monkeypatch)
    cleanup = manager._final_sqlite_cleanup
    offset = 0
    monkeypatch.setattr(campaign, "time", SimpleNamespace(monotonic=lambda: time.monotonic() + offset,
                                                         sleep=time.sleep))

    def overrun(**kwargs):
        nonlocal offset
        result = cleanup(**kwargs)
        offset = manager._cleanup_reserve + 1
        return result

    monkeypatch.setattr(manager, "_final_sqlite_cleanup", overrun)
    assert manager.run() == 2
    status = campaign.campaign_status_v1(paths)
    assert status["state"] == "CLOSED" and status["certification_verdict"] == "FAIL"
    proof = status["lifecycle"]["certification"]["proofs"]["budget"]
    assert proof["cause"] == "CLEANUP_REPORT_RESERVE_EXCEEDED"
    assert campaign._read_json(paths.finalization)["finalization_status"] == "COMPLETE"


@pytest.mark.parametrize("versioned_campaign", ["certified"], indirect=True)
@pytest.mark.parametrize("stage,exit_code", [("readiness", 0), ("journal", 1)])
def test_post_close_error_preserves_terminal_publication(versioned_campaign, monkeypatch, capsys, stage, exit_code):
    paths, manager = _prepare_primary_close(versioned_campaign, monkeypatch)
    summary, append = campaign._campaign_readiness_summary, campaign._append_jsonl
    terminal = {}

    def fail_after_close():
        terminal.update({p: p.read_bytes() for p in (paths.lifecycle, paths.finalization)})
        raise RuntimeError("post-close failure")

    def readiness(*args, **kwargs):
        if campaign._read_json(paths.lifecycle)["state"] == "CLOSED":
            fail_after_close()
        return summary(*args, **kwargs)

    def journal(path, value):
        if path == paths.state_log and value.get("state") == "CLOSED":
            fail_after_close()
        return append(path, value)

    if stage == "readiness":
        monkeypatch.setattr(campaign, "_campaign_readiness_summary", readiness)
    else:
        monkeypatch.setattr(campaign, "_append_jsonl", journal)
    assert manager.run() == exit_code
    assert "RuntimeError:post-close failure" in capsys.readouterr().err
    assert terminal and all(p.read_bytes() == content for p, content in terminal.items())
    assert campaign._read_json(paths.lifecycle)["state"] == "CLOSED"
    assert campaign._read_json(paths.finalization)["finalization_status"] == "COMPLETE"
    assert campaign._read_json(paths.manager_pid)["exit"]["exit_code"] == exit_code
    assert not (paths.root / "reports/finalization-failure.json").exists()


@pytest.mark.parametrize("versioned_campaign", ["certified"], indirect=True)
@pytest.mark.parametrize("malformed,code,verdict", [(False, 0, "PASS"), (True, 2, "FAIL")])
def test_primary_close_records_certification_exit(versioned_campaign, malformed, code, verdict, monkeypatch, tmp_path):
    from m3m3.campaign import calibration_readiness_reassessment_v2 as cli
    from m3m3.dashboard.read_model_v1 import DashboardReadModelV1

    paths, manager = _prepare_primary_close(versioned_campaign, monkeypatch)
    if malformed:
        cleanup = manager._final_sqlite_cleanup

        def corrupt_replay(**kwargs):
            result = cleanup(**kwargs)
            path = paths.root / "reports/replay.json"
            campaign._atomic_json(path, {**campaign._read_json(path), "chains": ["solana"]})
            return result

        monkeypatch.setattr(manager, "_final_sqlite_cleanup", corrupt_replay)
    checkpoint = manager._checkpoint

    def measured_sweep(**kwargs):
        final = checkpoint(**kwargs)
        final["sqlite_integrity_barrier_wall_seconds"] = 300.1
        return final

    monkeypatch.setattr(manager, "_checkpoint", measured_sweep)
    assert manager.run() == code
    budget = campaign._read_json(paths.root / "reports/finalization-budget.json")
    estimate = budget["cleanup_estimate"]
    assert estimate["sweep_seconds"] == 300.1 and estimate["projected_replay_bytes"] > 0
    assert any(name.endswith("candidate-register.sqlite3") for name in estimate["additional_store_bytes"])
    assert budget["cleanup_report_reserve_seconds"] == campaign.certification.estimated_reserve(estimate) > 376
    exit_record = campaign._read_json(paths.manager_pid)["exit"]
    assert exit_record["exit_code"] == code and exit_record["lifecycle_state"] == "CLOSED"
    status = campaign.campaign_status_v1(paths)
    assert status["certification_verdict"] == status["lifecycle"]["certification_verdict"] == verdict
    assert status["lifecycle"]["replay_status"] == "MATCH"
    dashboard = DashboardReadModelV1(tmp_path, paths.campaign_id).status()
    assert dashboard["certification_verdict"] == dashboard["campaign_lifecycle"]["certification_verdict"] == verdict
    if malformed:
        proof = status["lifecycle"]["certification"]["proofs"]["replay"]
        assert proof["status"] == "FAIL" and proof["cause"]
        with pytest.raises(ValueError, match="CLOSE_CERTIFICATION_FAILED"):
            cli._require_campaign_certification(paths.feature_root)
    else:
        with pytest.raises(ValueError, match="INDEPENDENT_REPLAY_PENDING"):
            cli._require_campaign_certification(paths.feature_root)


@pytest.mark.parametrize("versioned_campaign", ["certified"], indirect=True)
def test_transient_publication_lock_retries_while_readers_see_pending(versioned_campaign, monkeypatch):
    paths, manager = _prepare_primary_close(versioned_campaign, monkeypatch)
    replace_file = os.replace
    polls = []
    waits = []

    def transient(source, path):
        if path == paths.root / campaign.certification.manifest.PUBLICATION:
            polls.append(campaign.campaign_status_v1(paths)["certification_verdict"])
            if sum(waits) < 3:
                error = PermissionError("temporary AV lock")
                error.winerror = 32
                raise error
        replace_file(source, path)

    publish = campaign._complete_publication

    def with_lock(*args, **kwargs):
        with monkeypatch.context() as locked:
            locked.setattr(campaign, "time", SimpleNamespace(monotonic=lambda: sum(waits), sleep=waits.append))
            locked.setattr(os, "replace", transient)
            return publish(*args, **kwargs)

    monkeypatch.setattr(campaign, "_complete_publication", with_lock)
    assert manager.run() == 0
    assert 3 <= sum(waits) <= 3.5
    assert polls == ["PENDING"] * (len(waits) + 1)
    assert campaign.campaign_status_v1(paths)["certification_verdict"] == "PASS"


@pytest.mark.parametrize("versioned_campaign", ["certified"], indirect=True)
def test_unaffordable_dynamic_reserve_disqualifies_without_global_timeout(versioned_campaign, monkeypatch):
    paths, manager = _prepare_primary_close(versioned_campaign, monkeypatch)
    estimate = campaign._cleanup_estimate

    def huge(*args):
        return {**estimate(*args), "manifest_bytes": 5000 * campaign.certification.HASH_BYTES_PER_SECOND}

    monkeypatch.setattr(campaign, "_cleanup_estimate", huge)
    assert manager.run() == 2
    status = campaign.campaign_status_v1(paths)
    assert status["state"] == "CLOSED" and status["certification_verdict"] == "FAIL"
    proof = status["lifecycle"]["certification"]["proofs"]["budget"]
    assert proof["cause"] == "CLEANUP_REPORT_RESERVE_UNAVAILABLE"
    budget = campaign._read_json(paths.root / "reports/finalization-budget.json")
    assert budget["status"] == "COMPLETE" and budget["remaining_seconds"] > 0
    assert budget["phases"][2]["discard_sample"]["allocated_seconds"] == 0


@pytest.mark.parametrize("versioned_campaign", ["certified"], indirect=True)
@pytest.mark.parametrize("available,outcome", [
    (260, "MATCH"), (260, "TIMED_OUT"), (251, "SKIPPED"), (250, "SKIPPED"), (0, "FAILED"),
])
def test_unaffordable_reserve_protects_cleanup_floor(versioned_campaign, monkeypatch, available, outcome):
    paths, manager = _prepare_primary_close(versioned_campaign, monkeypatch)
    estimate, write, replay = campaign._cleanup_estimate, campaign._atomic_json, manager._replay
    ledger = paths.root / campaign.certification.manifest.BUDGET
    now = None

    def clock():
        return time.monotonic() if now is None else now

    def advance_after_freeze(path, value):
        nonlocal now
        write(path, value)
        if (path == ledger and value["current_phase"] == "FREEZE_AND_QUIESCE"
                and value["phases"][-1]["status"] == "COMPLETE"):
            now = manager._close_deadline - available

    def slow_replay(*args, timeout_seconds, **kwargs):
        nonlocal now
        assert timeout_seconds == available - 251 > 0
        now += timeout_seconds
        if outcome == "TIMED_OUT":
            raise TimeoutError("REPLAY_TIMEOUT")
        return replay(*args, timeout_seconds=timeout_seconds, **kwargs)

    monkeypatch.setattr(campaign, "time", SimpleNamespace(monotonic=clock, sleep=time.sleep))
    if outcome != "TIMED_OUT":
        monkeypatch.setattr(campaign, "_cleanup_estimate", lambda *args: {**estimate(*args), "sweep_seconds": 300})
    monkeypatch.setattr(campaign, "_atomic_json", advance_after_freeze)
    monkeypatch.setattr(manager, "_replay", slow_replay)
    code = manager.run()
    budget = campaign._read_json(ledger)
    lifecycle = campaign._read_json(paths.lifecycle)
    if outcome == "FAILED":
        assert code == 1 and lifecycle["state"] == budget["status"] == "FAILED"
        assert budget["error"]["message"] == "STOPPING_TIMEOUT"
        return
    assert code == 2 and lifecycle["state"] == "CLOSED" and lifecycle["certification_verdict"] == "FAIL"
    assert lifecycle["certification"]["proofs"]["budget"]["cause"] == "CLEANUP_REPORT_RESERVE_UNAVAILABLE"
    assert budget["status"] == "COMPLETE" and budget["phases"][3]["allocated_seconds"] == max(0, available - 251)
    assert budget["phases"][4]["remaining_before_seconds"] == min(251, available)
    assert lifecycle["replay_status"] == budget["phases"][3]["replay_status"] == outcome
    assert campaign._read_json(paths.root / "reports/replay.json")["status"] == outcome
    assert campaign._read_json(paths.root / "reports/final-report.json")["replay_status"] == outcome
    assert campaign._read_json(paths.root / "reports/final-cleanup.json")["replay_status"] == outcome


@pytest.mark.parametrize("versioned_campaign", ["certified"], indirect=True)
def test_replay_rechecks_manifest_after_last_chain(versioned_campaign, tmp_path, monkeypatch):
    paths, manager, clock = versioned_campaign
    _request_versioned_close(manager, clock)
    manager._publish_close(manager._run_finalization([]), [])
    replay = offline_replay_v1.replay_chain_offline_v1
    # Lifecycle history is sealed but outside replay's own runtime/intake and
    # reference digests. Only the late full check can see this bit flip.

    def mutate(**kwargs):
        result = replay(**kwargs)
        if kwargs["work_root"].name == manager.chains[-1]:
            log = paths.state_log
            stamp = log.stat().st_mtime_ns
            raw = log.read_bytes()
            log.write_bytes(raw[:-1] + b" ")
            os.utime(log, ns=(stamp, stamp))
        return result

    monkeypatch.setattr(offline_replay_v1, "replay_chain_offline_v1", mutate)
    result = offline_replay_v1.offline_replay_campaign_v1(paths, work_dir=tmp_path / "late", executed_code_head=HEAD)
    assert all(row["status"] == "MATCH" for row in result["chains"].values())
    assert result["status"] == "ERROR" and result["sources_unchanged"] is False
    assert result["certification"]["cause"].startswith("CHANGED:SHA256:")
    assert result["certification"]["cause"].endswith("lifecycle.jsonl")


@pytest.mark.parametrize("versioned_campaign", ["certified"], indirect=True)
@pytest.mark.parametrize("dirty_at", ["start", "finish"])
def test_full_replay_on_copy_requires_clean_tree_and_ignores_operational_files(
        versioned_campaign, tmp_path, monkeypatch, capsys, dirty_at):
    original, manager, clock = versioned_campaign
    gecko = manager._gecko_budget_path()
    gecko.parent.mkdir(exist_ok=True)
    with closing(sqlite3.connect(gecko)) as db:
        db.execute("CREATE TABLE synthetic_budget(amount INTEGER)")
    _request_versioned_close(manager, clock)
    manager._publish_close(manager._run_finalization([]), [])
    paths = campaign.CampaignPathsV1.create(original.campaign_id, tmp_path / "copy")
    shutil.copytree(tmp_path / "data", paths.repository_root / "data", copy_function=shutil.copyfile)
    excluded = ("logs/manager.log", "control/stop.request.json", "control/checkpoint.request.json",
                "process/manager.json", "process/.manager.json.exit.tmp", "process/campaign-state.json",
                "process/campaign-state.json.writer.lock", "process/campaign-state.json.writer.lock.gate",
                "process/campaign-state.json.writer.lock.stale.old")
    for name in excluded:
        campaign._atomic_json(paths.root / name, {"unused": True})
    original_open = Path.open

    def guard(path, *args, **kwargs):
        if path.is_relative_to(paths.root) and path.relative_to(paths.root).as_posix() in excluded:
            pytest.fail(f"replay read operational file {path}")
        return original_open(path, *args, **kwargs)

    monkeypatch.setattr(Path, "open", guard)
    report = offline_replay_v1.offline_replay_campaign_v1(paths, work_dir=tmp_path / "clean", executed_code_head=HEAD)
    assert report["status"] == "MATCH" and report["executed_tree_clean"] is True
    lifecycle = campaign._read_json(paths.lifecycle)
    contract = campaign._read_json(paths.contract)
    final = campaign._read_json(paths.root / "reports/final-report.json")
    # Evaluate against fresh local metadata on this timestamp-reset copy.
    assert campaign.certification.evaluate(paths.root, contract, final, paths.chains)["verdict"] == "PASS"
    campaign.certification.require_reassessment(paths.root, contract, lifecycle, paths.chains)
    checks = iter([dirty_at != "start", dirty_at != "finish"])
    monkeypatch.setattr(offline_replay_v1, "executing_tree_clean_v1", lambda: next(checks))
    report = offline_replay_v1.offline_replay_campaign_v1(paths, work_dir=tmp_path / "dirty", executed_code_head=HEAD)
    assert "replacing previous offline replay MATCH" in capsys.readouterr().err
    assert report["executed_tree_clean"] is False and report["status"] == "ERROR"
    assert campaign._read_json(paths.readiness_root / "offline-replay.json") == report
    with pytest.raises(ValueError, match="INDEPENDENT_REPLAY_ERROR"):
        campaign.certification.require_reassessment(paths.root, contract, lifecycle, paths.chains)


@pytest.mark.parametrize("versioned_campaign", ["certified"], indirect=True)
def test_successful_certified_retry_seals_complete_attempt(versioned_campaign):
    paths, manager, clock = versioned_campaign
    _request_versioned_close(manager, clock)
    pid = manager.market_process.pid
    campaign._atomic_json(paths.manager_pid, {
        "campaign_id": paths.campaign_id, "pid": pid, "process_create_time": manager._market_launch_time,
    })
    campaign._transition(paths, "STOPPING", manager_pid=pid)
    manager._close_pipeline(clean=False)
    reopened = campaign.ProspectiveCalibrationCampaignV1(paths)
    assert reopened.resume_close() == 0
    retry = paths.root / "reports/close-attempts/0001/retry.json"
    assert campaign._read_json(retry)["status"] == "COMPLETE"
    assert campaign.campaign_status_v1(paths)["certification_verdict"] == "PASS"
    retry.write_bytes(b"{}")
    assert campaign.campaign_status_v1(paths)["certification_verdict"] == "FAIL"
