"""Frozen old evidence and end-to-end synthetic pools/multi transactions."""
from contextlib import closing
from hashlib import sha256
from http.client import IncompleteRead
from io import BytesIO
import json
import os
from pathlib import Path, PurePosixPath
import sqlite3
import subprocess
import sys
from threading import Event
from unittest.mock import Mock
from urllib.error import HTTPError

import pytest

from m3m3.campaign import channel_bytes_v1 as counters
from m3m3.campaign import close_manifest_v1 as manifest
from m3m3.campaign import liquidity_loss_v1 as liquidity
from m3m3.campaign import market_originals_v1 as originals
from m3m3.campaign import outcome_reference_v1 as ref
from m3m3.campaign import outcome_reference_v2 as v2
from m3m3.campaign import prospective_calibration_campaign_v1 as campaign
from m3m3.campaign import reference_coverage_v1 as coverage
from m3m3.decision.signal_contract_v1 import canonical_digest
from test_outcome_reference_v2 import Clock, at, collector, register


def contract(policy):
    return campaign.campaign_contract_v1(
        campaign.CampaignPathsV1("golden", PurePosixPath("/shadow")), policy,
        created_at_utc="2026-12-01T00:00:00Z", code_head="a" * 40,
    )


def test_legacy_bool_contract_file_and_replay_golden_from_1a68546(tmp_path):
    policy = campaign.CampaignPolicyV1(reference_scheduler="v2")
    frozen = contract(policy)
    campaign._atomic_json(tmp_path / "contract.json", frozen)
    assert sha256((tmp_path / "contract.json").read_bytes()).hexdigest() == (
        "73b017c678a401bdff1405cf9b0895ffa5f995e7d5ffa97faf43ba63c38892a9")
    assert not campaign._policy_from_contract(frozen).capture_market_originals
    clock = Clock()

    def fetch(pools):
        return {p: {"assets": {"base": f"solana_{p}"}, "base_token_price_usd": True,
                    "reserve_in_usd": True} for p in pools}, None, None

    worker = collector(tmp_path, clock, fetch)
    with closing(worker._open()) as db:
        with db:
            register(worker, db, "old")
        clock.seconds = 130
        worker.tick(db)
        worker.tick(db, final_at=at(440))
        assert not ref.sample.table_exists(db, originals.TABLE)
        assert db.execute("SELECT price_usd FROM marks WHERE point='entry'").fetchone() == (1.0,)
        proof = v2.replay_scheduler(db, at(440), at(0), 60, None)
        assert canonical_digest(proof) == "492da6c7b4062b647e965dd5f3ae03fe5d99029a56ec2c8096d0cdde71bbddb0"
    if sqlite3.sqlite_version == "3.49.1":
        assert sha256(worker.path.read_bytes()).hexdigest() == "156181521a1da578ee8635b367af9f8077133b55f64188bff3af644578d0536d"
    assert not (tmp_path / "logs").exists()


def test_version_is_opt_in_frozen_and_requires_v2():
    with pytest.raises(ValueError, match="scheduler v2"):
        campaign.CampaignPolicyV1(capture_market_originals=True)
    with pytest.raises(SystemExit):
        campaign.main(["start", "--capture-market-originals"])
    policy = campaign.CampaignPolicyV1(reference_scheduler="v2", capture_market_originals=True)
    frozen = contract(policy)
    assert frozen["policy"]["market_originals_version"] == originals.VERSION
    assert campaign._policy_from_contract(frozen) == policy
    frozen["policy"]["market_originals_version"] = "future"
    frozen["policy_digest"] = canonical_digest(frozen["policy"])
    del frozen["contract_digest"]
    frozen["contract_digest"] = canonical_digest(frozen)
    with pytest.raises(ValueError, match="INVALID_MARKET_ORIGINALS_VERSION"):
        campaign._policy_from_contract(frozen)


@pytest.mark.parametrize("enabled,version,mib", [
    (False, originals.VERSION, 256), (True, originals.LEGACY_VERSION, 256), (True, originals.VERSION, 512),
])
def test_frozen_reference_limit_on_open_and_resume(tmp_path, enabled, version, mib):
    policy = campaign.CampaignPolicyV1(reference_scheduler="v2", capture_market_originals=enabled,
                                       market_originals_version=version)
    frozen = contract(policy)
    if mib == 512:
        assert frozen["policy"]["reference_store_max_bytes"] == 512 * 1024**2
    else:
        assert "reference_store_max_bytes" not in frozen["policy"]
    restored = campaign._policy_from_contract(frozen)
    assert restored.to_dict() == frozen["policy"]
    for _ in range(2):
        worker = collector(tmp_path, Clock(), ref.fetch_pool_marks, capture_market_originals=enabled,
                           originals_version=restored.market_originals_version)
        with closing(worker._open()) as db:
            pages, = db.execute("PRAGMA max_page_count").fetchone()
            page_size, = db.execute("PRAGMA page_size").fetchone()
            assert pages * page_size == mib * 1024**2
    for limit in ([None, 256 * 1024**2, 512.0 * 1024**2] if mib == 512 else [512 * 1024**2]):
        if limit is None:
            del frozen["policy"]["reference_store_max_bytes"]
        else:
            frozen["policy"]["reference_store_max_bytes"] = limit
        frozen["policy_digest"] = canonical_digest(frozen["policy"])
        del frozen["contract_digest"]
        frozen["contract_digest"] = canonical_digest(frozen)
        with pytest.raises(ValueError, match="INVALID_REFERENCE_STORE_CAP"):
            campaign._policy_from_contract(frozen)


def body(price="1.20", reserve=10, extra="more"):
    return (json.dumps({"data": [
        {"type": "pool", "attributes": {"address": "mint", "reserve_in_usd": reserve,
                                        "base_token_price_usd": price, "volume_usd": extra},
         "relationships": {"base_token": {"data": {"id": "solana_mint"}}}},
        {"type": "pool", "attributes": {"address": "other"}},
    ], "included": [{"original": True}]}, indent=2) + "\r\n").encode()


class Response(BytesIO):
    status = 200
    headers = {"Content-Type": "application/json; secret=headerSecret", "Authorization": "Bearer headerSecret",
               "Set-Cookie": "headerSecret"}
    url = "https://example.invalid/path?api_key=querySecret"


def setup_worker(root, *, enabled=True):
    clock = Clock()
    worker = v2.OutcomeReferenceV2(root / "outcome-reference.sqlite3", root / "m", root / "b", root / "l",
                                    clock=clock, campaign_start=at(0), capture_market_originals=enabled)
    with closing(worker._open()) as db, db:
        register(worker, db, "mint")
    clock.seconds = 130
    return worker


def capture(root, monkeypatch, raw, *, enabled=True):
    worker = setup_worker(root, enabled=enabled)
    calls = []

    def opener(request, timeout):
        calls.append((request.full_url, timeout))
        if isinstance(raw, Exception):
            raise raw
        return Response(raw)

    monkeypatch.setattr(ref, "urlopen", opener)
    with closing(worker._open()) as db:
        worker.tick(db)
        worker.tick(db, final_at=at(440))
    assert calls == [(ref.BASE_URL + "/networks/solana/pools/multi/mint", 8)]
    return worker


def replay(db, enabled=True):
    return v2.replay_scheduler(db, at(440), at(0), 60, None, capture_market_originals=enabled)


def test_cleanup_prices_full_originals_store_and_preserves_sample_and_replay_budget():
    # Prior 2x register control. Replace the 64 MiB reference in both passes.
    cert = campaign.certification
    estimate = dict(sweep_bytes=8765100144, sweep_seconds=356.438, projected_replay_bytes=1544233016,
                    additional_store_bytes={"other": 2516807680, "reference": originals.STORE_MAX_BYTES},
                    manifest_bytes=11407582056 - 64 * 1024**2 + originals.STORE_MAX_BYTES,
                    hash_bytes_per_second=cert.HASH_BYTES_PER_SECOND)
    reserve = cert.estimated_reserve(estimate)
    assert reserve == 840
    remaining = 3017.891  # of 4200 seconds at the previous sample allocation
    assert (remaining - reserve - 300 - cert.COVERAGE_SECONDS) / cert.SAMPLE_DIVISOR >= cert.MIN_SAMPLE_SECONDS


def test_same_projection_and_digest_exact_original_manifest_and_reserve(tmp_path, monkeypatch):
    paths = campaign.CampaignPathsV1.create("test", tmp_path)
    paths.root.mkdir(parents=True)
    paths.market_db.parent.mkdir(parents=True, exist_ok=True)
    paths.market_db.write_bytes(bytes(1024))
    raw = body(extra="v" * 64000)
    old = capture(tmp_path, monkeypatch, raw, enabled=False)
    new = capture(paths.root, monkeypatch, raw)
    with closing(ref.readonly(old.path)) as before, closing(ref.readonly(new.path)) as db:
        assert replay(before, False) == replay(db)
        for table in ("responses", "requests", "marks", "attempts", "reference_slots_v2"):
            sql = f"SELECT * FROM {table}"
            assert before.execute(sql).fetchall() == db.execute(sql).fetchall()
        assert originals.verify_market_originals(db) == 1
        assert db.execute(f"SELECT * FROM {originals.TABLE}").fetchall() == [(
            1, ref.SOURCE, "/api/v2/networks/solana/pools/multi/mint", at(130), at(130), at(130), 200,
            "application/json", originals.VERSION, sha256(raw).hexdigest(), len(raw), raw)]
        assert "volume_usd" not in db.execute("SELECT data_json FROM responses").fetchone()[0]
        with pytest.raises(ValueError, match="POLICY_MISMATCH"):
            replay(db, False)
    contents = new.path.read_bytes()
    assert b"headerSecret" not in contents and b"querySecret" not in contents
    key = new.path.relative_to(tmp_path).as_posix()
    estimate = campaign._cleanup_estimate(paths, 1)
    assert estimate["additional_store_bytes"][key] == len(contents) > len(raw)
    assert estimate["manifest_bytes"] == len(contents) + paths.market_db.stat().st_size
    sealed = manifest.capture(paths.root)
    assert sealed[key]["sha256"] == sha256(contents).hexdigest()
    with closing(sqlite3.connect(new.path)) as db, db:
        db.execute(f"UPDATE {originals.TABLE} SET body=?", (raw.replace(b"vv", b"xx"),))
    assert manifest.capture(paths.root)[key]["sha256"] != sealed[key]["sha256"]


@pytest.mark.parametrize("value", [True, False])
@pytest.mark.parametrize("field,reason", [("price", "INVALID_PRICE_BOOLEAN"), ("reserve", "INVALID_RESERVE_BOOLEAN")])
def test_bool_is_invalid_at_capture_close_coverage_and_replay(tmp_path, monkeypatch, field, reason, value):
    worker = capture(tmp_path, monkeypatch, body(**{field: value}))
    with closing(sqlite3.connect(worker.path)) as db:
        assert db.execute("SELECT reason,price_usd FROM marks WHERE point='entry'").fetchone() == (reason, None)
        assert db.execute("SELECT reason FROM attempts").fetchall() == [(reason,)]
        assert replay(db) == v2.close_evidence(db, at(440), at(0), reject_bool=True)
        db.execute("UPDATE marks SET reason='AVAILABLE',price_usd=1 WHERE point='entry'")
        # A REAL 1.0 alone cannot prove the price was numeric.
        assert coverage._marks(db, at(440), reject_bool=True)["admitted", "mint", "entry"] == (reason, None)
        proof = v2.close_evidence(db, at(440), at(0), reject_bool=True)
        assert any(row["cause"] == reason for row in proof["skipped_by_cause"])
        with pytest.raises(ValueError, match="TERMINAL_MARK_MISMATCH"):
            replay(db)
    assert coverage.point_outcome("AVAILABLE", True, None, None) == ("PRICE_CAPTURED", 1.0)
    assert coverage.point_outcome("AVAILABLE", value, None, None, reject_bool=True) == ("INVALID_PRICE", None)
    pool = json.loads(body(reserve=value))["data"][0]
    pool["id"] = "solana_mint"
    assert liquidity.token_pool_verdict(json.dumps({"data": [pool]}), "mint", "mint") == liquidity.UNVERIFIED
    derived = json.dumps(ref.pool_marks(body(reserve=value), ["mint"])[0])
    assert not liquidity.zero_payload_valid("mint", "mint", "base", derived, sha256(derived.encode()).hexdigest(),
                                            None, None, '["mint"]')


@pytest.mark.parametrize("damage", ["missing", "hash", "derived", "orphan", "time", "version", "link"])
def test_verification_fails_closed_even_if_digests_are_recomputed(tmp_path, monkeypatch, damage):
    worker = capture(tmp_path, monkeypatch, body())
    with closing(sqlite3.connect(worker.path)) as db:
        table = originals.TABLE
        if damage == "derived":
            db.execute("UPDATE responses SET data_json='{}',digest=?", (sha256(b"{}").hexdigest(),))
        elif damage == "link":
            raw = body(price="8.88")
            db.execute(f"UPDATE {table} SET body=?,sha256=?", (raw, sha256(raw).hexdigest()))
        else:
            db.execute({"missing": f"DELETE FROM {table}", "hash": f"UPDATE {table} SET sha256=zeroblob(64)",
                        "orphan": "DELETE FROM responses", "time": f"UPDATE {table} SET started_at='wrong'",
                        "version": f"UPDATE {table} SET capture_version='unknown'"}[damage])
        with pytest.raises(ValueError, match="MARKET_ORIGINAL"):
            replay(db)


@pytest.mark.parametrize("response,raw,code,error", [
    (b"{}", b"{}", 200, "INVALID_RESPONSE"),
    (HTTPError(Response.url, 429, "throttle", Response.headers, BytesIO(b'{"slow":1}')), b'{"slow":1}', 429, "HTTP_ERROR"),
    (TimeoutError(), b"", None, "TIMEOUT"),
])
def test_failure_linkage(tmp_path, monkeypatch, response, raw, code, error):
    worker = capture(tmp_path, monkeypatch, response)
    with closing(ref.readonly(worker.path)) as db:
        assert db.execute(f"SELECT body,http_code FROM {originals.TABLE}").fetchone() == (raw, code)
        assert db.execute("SELECT error FROM responses").fetchone() == (error,)
        assert replay(db)["requests"] == 1


@pytest.mark.parametrize("status,media,raw", [
    (200, "application/json", b"NaN"), (200, "application/json", b"{"),
    (503, "text/html", b"<html>Client IP 192.0.2.89</html>"),
    (429, "application/json", b"<html>Client IP 192.0.2.89</html>"), (204, "text/plain", b""),
])
def test_non_json_metadata_only_and_empty_error_link(tmp_path, monkeypatch, status, media, raw):
    def opener(request, timeout):
        headers = {"Content-Type": media + "; charset=utf-8"}
        if status >= 400:
            raise HTTPError(Response.url, status, "wait", headers, BytesIO(raw))
        response = Response(raw)
        response.status, response.headers = status, headers
        return response

    worker = setup_worker(tmp_path)
    monkeypatch.setattr(ref, "urlopen", opener)
    with closing(worker._open()) as db:
        worker.tick(db)
        worker.tick(db, final_at=at(440))
        assert worker.rejected_originals == {"NON_JSON_MARKET_ORIGINAL": 1}
        assert db.execute(f"SELECT * FROM {originals.TABLE}").fetchall() == []
        assert db.execute(f"SELECT * FROM {originals.OMISSIONS}").fetchall() == [
            (1, sha256(raw).hexdigest(), len(raw), media, status, "NON_JSON_MARKET_ORIGINAL")]
        assert replay(db) == v2.close_evidence(db, at(440), at(0), reject_bool=True)
        assert db.execute("SELECT data_json,error,http_code FROM responses").fetchone() == (
            "{}", "HTTP_ERROR" if status >= 400 else "INVALID_RESPONSE", status if status >= 400 else None)
        db.execute("UPDATE responses SET data_json='[]',digest=?", (sha256(b"[]").hexdigest(),))
        with pytest.raises(ValueError, match="MARKET_ORIGINAL_LINK"):
            originals.verify_market_originals(db)
        db.rollback()
        db.execute(f"UPDATE {originals.OMISSIONS} SET reason='unknown'")
        with pytest.raises(ValueError, match="MARKET_ORIGINAL_OMISSION"):
            originals.verify_market_originals(db)
    assert all(b"192.0.2.89" not in p.read_bytes() for p in tmp_path.rglob("*") if p.is_file())
    stats = counters.summary(tmp_path, at(0), at(440))["channels"][counters.PRICE]
    assert stats["bytes_received"] == len(raw) and stats["new_original_bytes_kept"] == 0


@pytest.mark.parametrize("raw", [body(extra={"api_key": "doNotKeep"}), b"x" * (ref.MAX_RESPONSE_BYTES + 1)],
                         ids=["credential-echo", "oversize"])
def test_unsafe_or_partial_body_never_commits(tmp_path, monkeypatch, raw):
    worker = capture(tmp_path, monkeypatch, raw)
    assert sum(worker.rejected_originals.values()) == 1
    path = tmp_path / "outcome-reference.sqlite3"
    assert b"doNotKeep" not in path.read_bytes()
    with closing(ref.readonly(path)) as db:
        assert db.execute("SELECT COUNT(*) FROM responses").fetchone() == (0,)
        assert originals.verify_market_originals(db) == 0


@pytest.mark.parametrize("fault", ["exit", "full"])
def test_kill_or_sqlite_full_leaves_only_the_request_and_recovers(tmp_path, monkeypatch, fault):
    worker = setup_worker(tmp_path)
    if fault == "exit":
        # Exit after both inserts but before the connection context commits.
        code = """
import os, sys
from pathlib import Path
from test_market_originals_v1 import setup_worker, ref, Response, body
worker = setup_worker(Path(sys.argv[1]))
ref.urlopen = lambda *a, **kw: Response(body())
db = worker._open()
db.set_trace_callback(lambda sql: os._exit(73) if sql.startswith("INSERT INTO reference_response_inputs") else None)
worker.tick(db)
"""
        env = dict(os.environ, PYTHONPATH=os.pathsep.join(str(Path(p).resolve()) for p in ("src", "tests/unit")))
        assert subprocess.run([sys.executable, "-c", code, str(tmp_path)], env=env, timeout=60).returncode == 73
    else:
        monkeypatch.setattr(ref, "urlopen", lambda *a, **kw: Response(body(extra="x" * 300000)))
        with closing(worker._open()) as db:
            pages = db.execute("PRAGMA page_count").fetchone()[0]
            db.execute(f"PRAGMA max_page_count={pages + 2}")
            with pytest.raises(sqlite3.OperationalError) as failure:
                worker.tick(db)
            assert failure.value.sqlite_errorcode == sqlite3.SQLITE_FULL
        stats = counters.summary(tmp_path, at(0), at(440))["channels"][counters.PRICE]
        assert stats["requests_made"] == 1 and stats["bytes_received"] > 300000
        assert stats["new_original_bytes_kept"] == 0
    with closing(worker._open()) as db:
        assert db.execute("PRAGMA integrity_check").fetchone() == ("ok",)
        assert db.execute("SELECT count(*) FROM requests").fetchone() == (1,)
        for table in ("responses", "reference_response_inputs_v2", originals.TABLE, "marks", "attempts"):
            assert db.execute(f"SELECT COUNT(*) FROM {table}").fetchone() == (0,)
        worker.tick(db, final_at=at(440))
        assert replay(db)["interrupted_requests"] == 1


def test_identical_bodies_across_resume_have_distinct_links_and_common_hash(tmp_path, monkeypatch):
    raw = body()
    monkeypatch.setattr(ref, "urlopen", lambda *a, **kw: Response(raw))
    worker = setup_worker(tmp_path)
    with closing(worker._open()) as db:
        worker.tick(db)
    with pytest.raises(ValueError, match="ORIGINALS_POLICY_MISMATCH"):
        setup_worker(tmp_path, enabled=False)
    worker = setup_worker(tmp_path)
    worker.clock.seconds = 390
    with closing(worker._open()) as db:
        worker.tick(db)
        worker.tick(db, final_at=at(450))
        assert originals.verify_market_originals(db) == 2
        assert db.execute(f"SELECT request_id,sha256 FROM {originals.TABLE} ORDER BY 1").fetchall() == [
            (i, sha256(raw).hexdigest()) for i in (1, 2)]
        proof = v2.replay_scheduler(db, at(450), at(0), 60, None, capture_market_originals=True)
        assert proof["coverage"][0]["pairs"] == 1


@pytest.mark.parametrize("declared,reason", [
    (len(body()) + 1, "INCOMPLETE_MARKET_ORIGINAL"), (ref.MAX_RESPONSE_BYTES + 10, "MARKET_ORIGINAL_TOO_LARGE"),
])
def test_incomplete_content_length_aborts_before_projection(tmp_path, monkeypatch, declared, reason):
    worker = setup_worker(tmp_path)
    partial = Response(body())
    partial.headers = {"Content-Length": str(declared)}
    monkeypatch.setattr(ref, "urlopen", lambda *a, **kw: partial)
    with closing(worker._open()) as db:
        worker.tick(db)
        assert worker.rejected_originals == {reason: 1}
        assert db.execute("SELECT COUNT(*) FROM responses").fetchone() == (0,)
        assert originals.verify_market_originals(db) == 0


@pytest.mark.parametrize("fault,status", [
    (fault, status) for fault in ("timeout", "reset", "partial", "short", "oversize", "oversize-length", "unsafe")
    for status in (200, 429, 503)
] + [("redirect", 200)])
def test_failed_body_read_is_interrupted_and_preserves_cooldown(tmp_path, monkeypatch, caplog, status, fault):
    class Broken(Response):
        def read(self, size):
            if fault == "timeout":
                raise TimeoutError()
            if fault == "reset":
                raise ConnectionResetError()
            if fault == "partial":
                raise IncompleteRead(b"partial", 40)
            return super().read(size)

    worker = setup_worker(tmp_path)
    worker.shared_budget = Mock()
    first = {"short": b"short", "oversize": b"x" * (ref.MAX_RESPONSE_BYTES + 1),
             "unsafe": body(extra={"apiKey": "doNotKeep"})}.get(fault, b"")
    headers = {"Content-Length": "50"} if fault == "short" else Response.headers
    if fault == "oversize-length":
        first = b"x" * (ref.MAX_RESPONSE_BYTES + 1)
        headers = {"Content-Length": str(len(first) + 99)}
    good = body()
    calls = []

    def opener(request, timeout):
        calls.append(worker.clock.seconds)
        if len(calls) == 2:
            return Response(good)
        if fault == "redirect":
            raise ValueError("Invalid IPv6 URL in Location: doNotKeep")
        response = Broken(first)
        response.headers = headers
        if status != 200:
            raise HTTPError(Response.url, status, "wait", headers, response)
        return response

    # Advance only between completed ticks. Keep the actual worker loop, DB
    # connection, transport, transaction and shutdown path.
    complete = Event()
    wait = worker.stop_requested.wait

    def poll(timeout):
        if len(calls) == 1:
            worker.clock.seconds = 390
        else:
            complete.set()
            return wait(timeout)

    monkeypatch.setattr(worker.stop_requested, "wait", poll)
    monkeypatch.setattr(ref, "urlopen", opener)
    worker.start()
    try:
        assert complete.wait(5), worker.error
        assert worker.worker.is_alive()
    finally:
        worker.stop(at(440), 5, finalize=True)
    assert worker.error is None and calls == [130, 390]
    assert worker.shared_budget.pause_until.call_count == int(status == 429)
    if status == 429:
        worker.shared_budget.pause_until.assert_called_once_with(ref.parse_utc(at(130)).timestamp() + 60)
    reason = {"unsafe": "UNSAFE_MARKET_ORIGINAL", "oversize": "MARKET_ORIGINAL_TOO_LARGE",
              "oversize-length": "MARKET_ORIGINAL_TOO_LARGE", "redirect": "MISSING_MARKET_ORIGINAL"}.get(
        fault, "INCOMPLETE_MARKET_ORIGINAL")
    report = worker.report()
    assert report["rejected_originals"] == {reason: 1}
    assert reason in caplog.text and "doNotKeep" not in caplog.text
    with closing(ref.readonly(worker.path)) as db:
        for table in ("responses", "reference_response_inputs_v2", originals.TABLE, "attempts"):
            assert db.execute(f"SELECT DISTINCT request_id FROM {table}").fetchall() == [(2,)]
        assert db.execute("SELECT price_usd FROM marks WHERE reason='AVAILABLE'").fetchall() == [(1.2,)]
        assert originals.verify_market_originals(db) == 1
        assert replay(db) == report["scheduler_evidence"]
        assert report["scheduler_evidence"]["interrupted_requests"] == 1
    stats = counters.summary(tmp_path, at(0), at(440))["channels"][counters.PRICE]
    assert stats["requests_made"] == 2 and stats["new_original_bytes_kept"] == len(good)
    assert stats["bytes_received"] == len(good) + (7 if fault == "partial" else len(first))


@pytest.mark.parametrize("echo", [
    r'{"\u0061pi_key":"doNotKeep"}', '{"data":[{"Authorization":"doNotKeep"}]}',
    '{"error":{"clientSecret":"doNotKeep"},"error":{}}', '{"proxy-authorization":"doNotKeep"}',
])
def test_sensitive_error_body_excluded_before_any_response_insert(tmp_path, monkeypatch, echo):
    worker = setup_worker(tmp_path)
    error = HTTPError(Response.url, 403, "denied", Response.headers, BytesIO(echo.encode()))

    def opener(request, timeout):
        raise error

    monkeypatch.setattr(ref, "urlopen", opener)
    with closing(worker._open()) as db:
        trace = []
        db.set_trace_callback(trace.append)
        worker.tick(db)
        assert worker.rejected_originals == {"UNSAFE_MARKET_ORIGINAL": 1}
        assert not any(sql.startswith("INSERT INTO responses") for sql in trace)
        assert originals.verify_market_originals(db) == 0
    assert all(b"doNotKeep" not in p.read_bytes() for p in tmp_path.rglob("*") if p.is_file())


@pytest.mark.parametrize("damage", ["missing", "orphan", "duplicate", "bad_hash", "bad_length", "bad_status"])
def test_non_json_evidence_fails_closed(tmp_path, monkeypatch, damage):
    worker = capture(tmp_path, monkeypatch, body() if damage == "duplicate" else b"<html>proxy</html>")
    with closing(sqlite3.connect(worker.path)) as db:
        table = originals.OMISSIONS
        db.execute({
            "missing": f"DELETE FROM {table}",
            "orphan": f"INSERT INTO {table} SELECT 5,sha256,byte_length,content_type,http_code,reason FROM {table}",
            "duplicate": f"INSERT INTO {table} VALUES(1,lower(hex(zeroblob(32))),10,'text/html',200,'NON_JSON_MARKET_ORIGINAL')",
            "bad_hash": f"UPDATE {table} SET sha256='x'",
            "bad_length": f"UPDATE {table} SET byte_length=-1",
            "bad_status": f"UPDATE {table} SET http_code=429",
        }[damage])
        with pytest.raises(ValueError, match="MARKET_ORIGINAL"):
            replay(db)


def test_historical_capture_replays_under_original_contract_only(tmp_path, monkeypatch):
    worker = collector(tmp_path, Clock(), ref.fetch_pool_marks, capture_market_originals=True,
                       originals_version=originals.LEGACY_VERSION)
    monkeypatch.setattr(ref, "urlopen", lambda *a, **kw: Response(body()))
    with closing(worker._open()) as db:
        with db:
            register(worker, db, "mint")
        worker.clock.seconds = 130
        worker.tick(db)
        worker.tick(db, final_at=at(440))
        assert not ref.sample.table_exists(db, originals.OMISSIONS)
        assert v2.replay_scheduler(db, at(440), at(0), 60, None, capture_market_originals=True,
                                   originals_version=originals.LEGACY_VERSION)["requests"] == 1
        with pytest.raises(ValueError, match="ORIGINALS_POLICY_MISMATCH"):
            replay(db)
        db.executescript(originals.OMISSION_SCHEMA)
        with pytest.raises(ValueError, match="MARKET_ORIGINAL_METADATA"):
            replay(db)


@pytest.mark.parametrize("status,raw", [(200, b"<html>bad</html>"), (429, b"error code: 1015"), (200, b"NaN")])
def test_legacy_resume_retains_complete_non_json_entities(tmp_path, monkeypatch, status, raw):
    def resume():
        return collector(tmp_path, Clock(), ref.fetch_pool_marks, capture_market_originals=True,
                         originals_version=originals.LEGACY_VERSION)

    worker = resume()
    with closing(worker._open()) as db, db:
        register(worker, db, "mint")
    response = Response(raw) if status == 200 else HTTPError(Response.url, status, "wait", Response.headers, BytesIO(raw))
    monkeypatch.setattr(ref, "urlopen", Mock(side_effect=[response]))
    worker = resume()
    worker.clock.seconds = 130
    with closing(worker._open()) as db:
        worker.tick(db)
        worker.tick(db, final_at=at(440))
        assert db.execute(f"SELECT body,http_code FROM {originals.TABLE}").fetchall() == [(raw, status)]
        assert not ref.sample.table_exists(db, originals.OMISSIONS)
        assert v2.replay_scheduler(db, at(440), at(0), 60, None, capture_market_originals=True,
                                   originals_version=originals.LEGACY_VERSION)["interrupted_requests"] == 0


def test_unsafe_pool_rejected_before_request_or_journal(tmp_path):
    worker = setup_worker(tmp_path)
    with closing(worker._open()) as db:
        with db:
            db.execute("UPDATE cohorts SET pool='mint?api_key=forbidden'")
        worker.fetch = lambda *a, **kw: pytest.fail("unsafe request")
        with pytest.raises(ValueError, match="UNSAFE_MARKET_ENDPOINT"):
            worker.tick(db)
        assert db.execute("SELECT count(*) FROM requests").fetchone() == (0,)


@pytest.mark.parametrize("price,reserve,expected", [(True, "9", "INVALID_PRICE_BOOLEAN"),
                                                    ("2", False, "INVALID_RESERVE_BOOLEAN")])
def test_quote_side_and_zero_anchor_do_not_bypass_strict_types(price, reserve, expected):
    record = {"assets": {"quote": "solana_mint"}, "reserve_in_usd": reserve,
              "base_token_price_usd": "1", "quote_token_price_usd": price}
    assert v2.price_mark_v2({"p": record}, "p", "quote", "mint", None, reject_bool=True)[1] == expected


@pytest.mark.parametrize("name", ["BEARER / SOL", "Top Secret: / SOL", "PASSWORD= / SOL",
                                  'https://example.invalid/?key=abc', '{"authorization":"abc"}'])
def test_public_token_fields_are_never_scanned(tmp_path, monkeypatch, name):
    payload = json.loads(body())
    payload["data"][0]["attributes"].update(name=name, symbol=name)
    raw = json.dumps(payload).encode()
    worker = capture(tmp_path, monkeypatch, raw)
    with closing(ref.readonly(worker.path)) as db:
        assert db.execute(f"SELECT body FROM {originals.TABLE}").fetchone() == (raw,)
        assert db.execute("SELECT price_usd FROM marks WHERE reason='AVAILABLE'").fetchall() == [(1.2,)]
        assert replay(db)["interrupted_requests"] == 0


def test_verifier_rejects_rehashed_credential_key_with_unchanged_projection(tmp_path, monkeypatch):
    worker = capture(tmp_path, monkeypatch, body())
    raw = body(extra={"access_token": "doNotKeep"})
    with closing(sqlite3.connect(worker.path)) as db:
        db.execute(f"UPDATE {originals.TABLE} SET body=?,byte_length=?,sha256=?",
                   (raw, len(raw), sha256(raw).hexdigest()))
        with pytest.raises(originals.UnsafeOriginal, match="UNSAFE_MARKET_ORIGINAL"):
            originals.verify_market_originals(db)

def test_crafted_available_boolean_rejected_by_coverage_reader_and_worker_report(tmp_path, monkeypatch):
    worker = capture(tmp_path, monkeypatch, body(price=True))
    with closing(sqlite3.connect(worker.path)) as db, db:
        db.execute("UPDATE marks SET reason='AVAILABLE',price_usd=1 WHERE point='entry'")
    with closing(sqlite3.connect(tmp_path / coverage.REGISTER_FILENAME)) as db, db:
        db.execute("CREATE TABLE candidate_events(sequence INTEGER)")
    worker.close_cutoff = at(440)
    for strict, expected in ((False, "PRICE_CAPTURED"), (True, "INVALID_PRICE_BOOLEAN")):
        policy = {"market_originals_version": originals.VERSION} if strict else {}
        (tmp_path / "contract.json").write_text(json.dumps({"policy": policy}))
        result = coverage.read_coverage_metrics(tmp_path, at(440), {}, chains=("solana",))
        assert result["rows"][0]["entry_reason_counts"] == {expected: 1}
        worker.capture_market_originals = strict
        causes = worker.report()["scheduler_evidence"]["skipped_by_cause"]
        assert any(row["cause"] == "INVALID_PRICE_BOOLEAN" for row in causes) is strict


def test_interrupted_429_retries_busy_shared_pause_and_blocks_local_slot(tmp_path, monkeypatch):
    clock = Clock()
    shared = Mock()
    busy = sqlite3.OperationalError("locked")
    busy.sqlite_errorcode = sqlite3.SQLITE_BUSY
    shared.pause_until.side_effect = [busy, None]
    worker = collector(tmp_path, clock, ref.fetch_pool_marks, budget=120, shared=shared, capture_market_originals=True)
    opener = Mock(side_effect=[HTTPError(Response.url, 429, "wait", {"Content-Length": "50"}, BytesIO(b"short")),
                               Response(body())])
    monkeypatch.setattr(ref, "urlopen", opener)
    with closing(worker._open()) as db:
        with db:
            for i in range(30):
                register(worker, db, f"mint{i}")
        for clock.seconds in (40, 70, 99):
            worker.tick(db)
        assert shared.pause_until.call_count == 2 and opener.call_count == 1
        assert shared.pause_until.call_args_list[0] == shared.pause_until.call_args_list[1]
        clock.seconds = 100
        worker.tick(db)
        assert opener.call_count == 2


def test_originals_capacity_guard_applies_before_creation_and_spawn(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(campaign, "_repo_root", lambda: tmp_path)
    monkeypatch.setattr(campaign, "_spawn_manager", lambda paths: pytest.fail("unsafe spawn"))
    assert campaign.main(["start", "--campaign-id", "oversize", "--reference-scheduler", "v2",
                          "--reference-requests-per-hour", "120", "--duration-seconds", "604800",
                          "--checkpoint-interval", "1800", "--capture-market-originals"]) == 2
    assert "REFERENCE_STORE_CAPACITY" in capsys.readouterr().err
    assert not campaign.CampaignPathsV1.create("oversize", tmp_path).root.exists()
    assert ref.STORE_PAGES == 65536
    for seconds, rate, enabled, allowed in [
        (7200, 120, True, True), (86400, 120, True, True), (604800, 120, True, False),
        (86400, 60, True, True), (86400, 120, False, True), (604800, 1, True, False),
        (32 * 3600, 96, True, True), (32 * 3600 + 1, 96, True, False),
    ]:
        policy = campaign.CampaignPolicyV1(duration_seconds=seconds, reference_scheduler="v2",
                                           reference_requests_per_hour=rate, capture_market_originals=enabled)
        # Reading a pre-existing contract must never be blocked by a new admission guard.
        assert campaign._policy_from_contract(contract(policy)) == policy
        name = f"start-{seconds}-{rate}-{int(enabled)}"
        options = dict(repository_root=tmp_path, code_head="a" * 40, created_at_utc=at(0))
        if allowed:
            assert campaign.create_campaign_v1(name, policy, **options).contract.is_file()
        else:
            with pytest.raises(originals.CapacityError, match="REFERENCE_STORE_CAPACITY"):
                campaign.create_campaign_v1(name, policy, **options)
            assert not campaign.CampaignPathsV1.create(name, tmp_path).root.exists()


@pytest.mark.parametrize("scheduler,enabled", [("v1", False), ("v2", False), ("v2", True)])
def test_reference_worker_sqlite_full_blocks_live_readers_before_next_checkpoint(tmp_path, scheduler, enabled):
    from m3m3.dashboard.read_model_v1 import DashboardReadModelV1

    policy = campaign.CampaignPolicyV1(duration_seconds=7200, reference_scheduler=scheduler,
                                       reference_requests_per_minute=1 if scheduler == "v1" else None,
                                       capture_market_originals=enabled, minimum_free_disk_bytes=0)
    paths = campaign.create_campaign_v1("worker", policy, repository_root=tmp_path, code_head="a" * 40)
    manager = campaign.ProspectiveCalibrationCampaignV1(paths)
    worker = manager.reference_outcomes = manager._reference_collector()
    dashboard = DashboardReadModelV1(tmp_path, paths.campaign_id)
    blocker = "REFERENCE_WORKER_FAILED"
    campaign._transition(paths, "RUNNING", manager_pid=os.getpid(), reason_codes=[])
    assert blocker not in campaign.campaign_status_v1(paths)["readiness_blockers"]
    assert blocker not in dashboard.readiness()["blockers"]

    def exhaust(db):
        pages, = db.execute("PRAGMA page_count").fetchone()
        db.execute(f"PRAGMA max_page_count={pages}")
        with db:
            db.execute("INSERT INTO requests(started_at,pools_json) VALUES('t',zeroblob(100000))")

    worker.tick = exhaust
    worker.start()
    worker.worker.join(5)
    assert not worker.worker.is_alive() and "database or disk is full" in worker.error
    status = campaign.campaign_status_v1(paths)
    assert status["checkpoint"] is None
    assert blocker in status["readiness_blockers"] and blocker in status["reason_codes"]
    assert blocker in dashboard.readiness()["blockers"]
    assert dashboard.status()["system_status"] == "DEGRADED"
    assert blocker in campaign.campaign_checkpoint_readiness_blockers_v1(paths)
    checkpoint = manager._checkpoint()
    assert blocker in checkpoint["readiness"]["blockers"]
    status = campaign.campaign_status_v1(paths)
    assert status["state"] == "DEGRADED" and blocker in status["lifecycle"]["reason_codes"]
    assert blocker in status["checkpoint"]["readiness"]["blockers"]


def _price_sequence(paths, monkeypatch, responses, *, restart_at=()):
    """Run real price transactions, replacing the manager at the specified request offsets."""
    opener = Mock(side_effect=responses)
    monkeypatch.setattr(ref, "urlopen", opener)
    boundaries = (0, *restart_at, len(responses))
    for start, stop in zip(boundaries, boundaries[1:]):
        manager = campaign.ProspectiveCalibrationCampaignV1(paths)
        worker = manager.reference_outcomes = manager._reference_collector()
        worker.clock, worker.shared_budget = Clock(), None
        with closing(worker._open()) as db:
            for index in range(start, stop):
                worker.clock.seconds = index * 60
                with db:
                    register(worker, db, f"mint{index}", origin=worker.clock.seconds)
                worker.clock.seconds += 95
                worker.tick(db)
                assert opener.call_count == index + 1
                yield worker.originals_blocked


@pytest.mark.parametrize("status,raw", [
    (429, b"error code: 1015"), (502, b"<html>proxy failure</html>"), (503, b""),
    (429, b'{"error":"slow"}'), (503, b'{"token":"private"}'), (204, b""),
])
def test_outage_neither_triggers_nor_resets_rejection_streak(tmp_path, monkeypatch, status, raw):
    policy = campaign.CampaignPolicyV1(reference_scheduler="v2", duration_seconds=7200, capture_market_originals=True)
    paths = campaign.create_campaign_v1("neutral", policy, repository_root=tmp_path, code_head="a" * 40,
                                        created_at_utc=at(0))
    outage = []
    for _ in range(6):
        if status >= 400:
            outage.append(HTTPError(Response.url, status, "wait", Response.headers, BytesIO(raw)))
        else:
            response = Response(raw)
            response.status = status
            outage.append(response)
    responses = [Response(b"bad") for _ in range(4)] + outage + [Response(b"bad")]
    assert list(_price_sequence(paths, monkeypatch, responses, restart_at=(10,))) == [False] * 10 + [True]
    with closing(ref.readonly(paths.root / "outcome-reference.sqlite3")) as db:
        assert originals.verify_market_originals(db) == (5 if b"private" in raw else 11)
        if not raw.startswith(b"{"):
            assert db.execute(f"SELECT count(*) FROM {originals.OMISSIONS} WHERE http_code=?", (status,)).fetchone() == (6,)


@pytest.mark.parametrize("pattern,first_alert", [
    ("BBBBG" * 4, 20),  # 80% with no five consecutive losses
    ("BG" * 10 + "BBBB", 24),  # evict a bad, then a good, then one of each
    ("BGGGG" * 10, None),
])
def test_rolling_rejection_window_survives_restart(tmp_path, monkeypatch, pattern, first_alert):
    policy = campaign.CampaignPolicyV1(reference_scheduler="v2", duration_seconds=7200, capture_market_originals=True)
    paths = campaign.create_campaign_v1("ratio", policy, repository_root=tmp_path, code_head="a" * 40,
                                        created_at_utc=at(0))
    responses = [Response(b"bad" if item == "B" else body()) for item in pattern]
    observed = list(_price_sequence(paths, monkeypatch, responses, restart_at=(9, 18)))
    assert observed == [first_alert is not None and i >= first_alert for i in range(1, len(pattern) + 1)]


def test_neutral_responses_do_not_dilute_or_fill_the_rolling_window(tmp_path, monkeypatch):
    policy = campaign.CampaignPolicyV1(reference_scheduler="v2", duration_seconds=7200, capture_market_originals=True)
    paths = campaign.create_campaign_v1("window", policy, repository_root=tmp_path, code_head="a" * 40,
                                        created_at_utc=at(0))
    responses = []
    for item in "BBBGG" * 4:
        response = Response(b"bad" if item == "B" else body())
        response.status = 299
        responses.extend([HTTPError(Response.url, 502, "wait", Response.headers, BytesIO(b"<html>")),
                          TimeoutError(), Response(b""), response])
    assert list(_price_sequence(paths, monkeypatch, responses, restart_at=(39,))) == [False] * 79 + [True]


def test_interrupted_and_omitted_history_survives_marker_loss_and_close_recovery(tmp_path, monkeypatch):
    policy = campaign.CampaignPolicyV1(reference_scheduler="v2", duration_seconds=7200, capture_market_originals=True)
    paths = campaign.create_campaign_v1("history", policy, repository_root=tmp_path, code_head="a" * 40,
                                        created_at_utc=at(0))
    responses = [Response(body(extra={"token": "private"})), Response(b"bad"), Response(b"bad"),
                 Response(b"bad"), Response(body(extra={"token": "private"})), Response(body())]
    assert list(_price_sequence(paths, monkeypatch, responses, restart_at=(4,))) == [False] * 4 + [True, True]
    marker = paths.root / campaign.ORIGINALS_REJECTION_MARKER
    marker.unlink()
    manager = campaign.ProspectiveCalibrationCampaignV1(paths)
    manager._close_anchor = {"cutoff_utc": at(440)}
    manager._close_reference_outcomes(clean=True)
    report = campaign._read_json(paths.root / "reports/outcome-reference.json")
    assert report["worker_error"] is None
    assert report["originals_blockers"] == [campaign.ORIGINALS_REJECTED]
    assert report["rejected_originals"] == {"UNSAFE_MARKET_ORIGINAL": 2, originals.NON_JSON: 3}
    assert report["omitted_originals"] == manager._omitted_originals_at_close == 3
    assert report["scheduler_evidence"]["interrupted_requests"] == 2
    assert marker.exists()


def test_rejection_alert_write_failure_keeps_worker_and_manager_signal(tmp_path, monkeypatch):
    policy = campaign.CampaignPolicyV1(reference_scheduler="v2", duration_seconds=7200, capture_market_originals=True)
    paths = campaign.create_campaign_v1("blocked", policy, repository_root=tmp_path, code_head="a" * 40)
    manager = campaign.ProspectiveCalibrationCampaignV1(paths)
    worker = manager.reference_outcomes = manager._reference_collector()
    with monkeypatch.context() as patch:
        patch.setattr(Path, "touch", Mock(side_effect=OSError("disk full")))
        for _ in range(5):
            worker._observe_original(200, 1, "INCOMPLETE_MARKET_ORIGINAL")
        Path.touch.assert_called_once()
    assert not (paths.root / campaign.ORIGINALS_REJECTION_MARKER).exists()
    assert manager._originals_blocked()
    assert worker.report()["originals_blockers"] == ["MARKET_ORIGINALS_SYSTEMATIC_REJECTION"]
    assert worker.error is None
    worker.stop_requested.set()
    assert campaign.ORIGINALS_REJECTED in manager._checkpoint()["readiness"]["blockers"]
    assert campaign.ORIGINALS_REJECTED in campaign.campaign_status_v1(paths)["readiness_blockers"]


@pytest.mark.parametrize("state", ["CLOSED", "FAILED"])
def test_terminal_readers_use_final_report_without_marker_or_checkpoint(tmp_path, state):
    from m3m3.dashboard.read_model_v1 import DashboardReadModelV1

    policy = campaign.CampaignPolicyV1(reference_scheduler="v2", duration_seconds=7200, capture_market_originals=True)
    paths = campaign.create_campaign_v1("terminal", policy, repository_root=tmp_path, code_head="a" * 40)
    campaign._transition(paths, state, reason_codes=[])
    blocker = campaign.ORIGINALS_REJECTED
    report = {"campaign_id": "foreign", "schema_version": "m3m3-prospective-calibration-final-report/v1",
              "originals_blockers": [blocker]}
    target = paths.root / "reports/final-report.json"
    campaign._atomic_json(target, report)
    assert blocker not in campaign.campaign_checkpoint_readiness_blockers_v1(paths)
    campaign._atomic_json(target, {**report, "campaign_id": paths.campaign_id})
    status = campaign.campaign_status_v1(paths)
    assert status["checkpoint"] is None
    assert blocker in status["readiness_blockers"] and blocker in status["reason_codes"]
    assert blocker in campaign.campaign_checkpoint_readiness_blockers_v1(paths)
    assert blocker in DashboardReadModelV1(tmp_path, paths.campaign_id).readiness()["blockers"]
    if state == "FAILED":
        assert "CAMPAIGN_FAILED" in status["readiness_blockers"]


def test_failure_before_final_report_preserves_memory_only_blocker(tmp_path, monkeypatch):
    policy = campaign.CampaignPolicyV1(reference_scheduler="v2", duration_seconds=7200, capture_market_originals=True)
    paths = campaign.create_campaign_v1("failure", policy, repository_root=tmp_path, code_head="a" * 40)
    manager = campaign.ProspectiveCalibrationCampaignV1(paths)
    worker = manager.reference_outcomes = manager._reference_collector()
    worker.originals_blocked = True
    monkeypatch.setattr(worker, "report", Mock(side_effect=OSError("report unavailable")))
    manager._record_finalization_failure(RuntimeError("close failed"))
    assert manager.reference_outcomes is None
    assert not (paths.root / "reports/final-report.json").exists()
    status = campaign.campaign_status_v1(paths)
    assert status["state"] == "FAILED"
    assert campaign.ORIGINALS_REJECTED in status["lifecycle"]["reason_codes"]
    assert campaign.ORIGINALS_REJECTED in status["readiness_blockers"]


def test_manager_restart_clears_stale_failure_before_reference_start(tmp_path, monkeypatch):
    policy = campaign.CampaignPolicyV1(reference_scheduler="v2", duration_seconds=7200, capture_market_originals=True)
    paths = campaign.create_campaign_v1("restart", policy, repository_root=tmp_path, code_head="a" * 40)
    manager = campaign.ProspectiveCalibrationCampaignV1(paths)
    stale = paths.root / campaign.REFERENCE_FAILURE_MARKER
    stale.parent.mkdir(exist_ok=True)
    stale.touch()
    rejected = paths.root / campaign.ORIGINALS_REJECTION_MARKER
    rejected.touch()
    seen = []
    worker = Mock()
    worker.start.side_effect = lambda: seen.append((stale.exists(), rejected.exists()))
    monkeypatch.setattr(manager, "_reference_collector", lambda: worker)
    monkeypatch.setattr(campaign, "IncrementalFusedCandidateLoaderV1", Mock(side_effect=RuntimeError("stop fixture")))
    with pytest.raises(RuntimeError, match="stop fixture"):
        manager._open_pipeline()
    assert seen == [(False, True)]
    assert not stale.exists() and rejected.exists()


@pytest.mark.parametrize("failure", ["unsafe", "html"])
def test_consecutive_rejections_block_live_and_latch_without_changing_proof(tmp_path, monkeypatch, failure):
    from m3m3.dashboard.read_model_v1 import DashboardReadModelV1

    policy = campaign.CampaignPolicyV1(duration_seconds=7200, reference_scheduler="v2",
                                       capture_market_originals=True, minimum_free_disk_bytes=0)
    paths = campaign.create_campaign_v1("reject", policy, repository_root=tmp_path, code_head="a" * 40,
                                        created_at_utc=at(0))
    manager = campaign.ProspectiveCalibrationCampaignV1(paths)
    dashboard = DashboardReadModelV1(tmp_path, paths.campaign_id)
    worker = manager._reference_collector()
    worker.clock, worker.shared_budget = Clock(), None
    blocker = "MARKET_ORIGINALS_SYSTEMATIC_REJECTION"
    campaign._transition(paths, "RUNNING", manager_pid=os.getpid(), reason_codes=[])
    bad = body(extra={"token": "private"}) if failure == "unsafe" else b"<html>proxy failure</html>"
    sequence = [bad] * 4 + [body()] + [bad] * 5 + [body()]
    opener = Mock(side_effect=[Response(raw) for raw in sequence])
    monkeypatch.setattr(ref, "urlopen", opener)
    with closing(worker._open()) as db:
        for index in range(len(sequence)):
            worker.clock.seconds = index * 60
            with db:
                register(worker, db, f"mint{index}", origin=worker.clock.seconds)
            worker.clock.seconds += 95
            worker.tick(db)
            assert opener.call_count == index + 1
            status = campaign.campaign_status_v1(paths)
            assert (blocker in status["readiness_blockers"]) is (index >= 9)
            assert (blocker in status["reason_codes"]) is (index >= 9)
            assert "REFERENCE_WORKER_FAILED" not in status["reason_codes"]
        assert status["checkpoint"] is None
        assert blocker in dashboard.readiness()["blockers"]
        assert dashboard.status()["system_status"] == "DEGRADED"
        checkpoint = manager._checkpoint()
        assert blocker in checkpoint["readiness"]["blockers"]
        assert blocker in campaign._read_json(paths.lifecycle)["reason_codes"]
        worker.close_cutoff = at(700)
        worker.tick(db, final_at=at(700))
        report = worker.report()
        assert report["originals_blockers"] == [blocker]
        assert report["worker_error"] is None
        assert sum(report["rejected_originals"].values()) == 9
        proof = v2.replay_scheduler(db, at(700), at(0), 60, None, capture_market_originals=True)
        assert proof == report["scheduler_evidence"]
        assert proof["interrupted_requests"] == (9 if failure == "unsafe" else 0)
        (paths.root / campaign.ORIGINALS_REJECTION_MARKER).unlink()
        assert v2.replay_scheduler(db, at(700), at(0), 60, None, capture_market_originals=True) == proof


def test_reference_start_failure_is_visible_before_first_checkpoint(tmp_path, monkeypatch):
    policy = campaign.CampaignPolicyV1(reference_scheduler="v2")
    paths = campaign.create_campaign_v1("startup", policy, repository_root=tmp_path, code_head="a" * 40)
    manager = campaign.ProspectiveCalibrationCampaignV1(paths)
    monkeypatch.setattr(manager, "_reference_collector", Mock(side_effect=RuntimeError("startup failed")))
    monkeypatch.setattr(campaign, "IncrementalFusedCandidateLoaderV1", Mock(side_effect=RuntimeError("stop fixture")))
    with pytest.raises(RuntimeError, match="stop fixture"):
        manager._open_pipeline()
    assert "REFERENCE_WORKER_FAILED" in campaign.campaign_status_v1(paths)["readiness_blockers"]
