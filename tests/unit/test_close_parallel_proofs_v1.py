from contextlib import closing
from dataclasses import replace
import errno
import hashlib
import json
from pathlib import Path
import sqlite3
import subprocess
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit

import pytest

from m3m3.campaign import close_sqlite_integrity_v1 as checker
from m3m3.campaign.close_rolling_proof_v1 import replay_seed_v1, seal_proof
from m3m3.campaign.prospective_calibration_campaign_v1 import (
    CampaignPolicyV1, ProspectiveCalibrationCampaignV1, _parser, _policy_from_contract, campaign_contract_v1,
    CampaignPathsV1,
)
from m3m3.campaign.tranche_series_v1 import (
    GapLimitsV1, TrancheSealV1, TrancheSeriesManifestV1, validate_tranche_index_v1,
)


def budget():
    return 30


def make_store(path):
    with closing(sqlite3.connect(path)) as db:
        db.execute("CREATE TABLE example (name TEXT NOT NULL)")
        db.execute("INSERT INTO example VALUES ('prefix')")
        db.commit()


def make_wal_store(writer):
    assert writer.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal"
    writer.execute("PRAGMA wal_autocheckpoint=0")
    writer.execute("CREATE TABLE example (blob BLOB)")
    writer.execute("INSERT INTO example VALUES (zeroblob(131072))")
    writer.commit()


def digests(root):
    return {path.name: hashlib.sha256(path.read_bytes()).hexdigest() for path in root.iterdir() if path.is_file()}


def job_for(path, allow_wal=False):
    return {"path": str(path), "stamp": checker.store_stamp(path), "allow_pinned_wal": allow_wal,
            "cut": {"at": "fixed", "rowid": 2}, "code": {"head": "a" * 40}}


def test_read_only_checker_matches_serial_sqlite_and_leaves_no_sidecars(tmp_path):
    path = tmp_path / "example.sqlite3"
    make_store(path)
    original = digests(tmp_path)
    result = checker.check_store(job_for(path))
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        assert result["integrity_check"] == [row[0] for row in db.execute("PRAGMA integrity_check")]
        assert result["page_count"] == db.execute("PRAGMA page_count").fetchone()[0]
    assert result["quick_check"] == ["ok"]
    assert digests(tmp_path) == original


@pytest.mark.parametrize("truncate", (False, True), ids=("committed-wal", "empty-wal"))
def test_pinned_wal_reads_committed_frames_then_detects_restart(tmp_path, monkeypatch, truncate):
    path = tmp_path / "example.sqlite3"
    connect = sqlite3.connect
    wal_index = checker._wal_index

    def connect_readonly(database, **kwargs):
        assert kwargs["uri"]
        assert parse_qs(urlsplit(database).query) == {"mode": ["ro"]}
        return connect(database, **kwargs)

    def source_wal_index(source):
        assert source == path
        return wal_index(source)

    with closing(sqlite3.connect(path)) as writer:
        make_wal_store(writer)
        if truncate:
            assert writer.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone() == (0, 0, 0)
        expected_pages = writer.execute("PRAGMA page_count").fetchone()[0]
        job = {**job_for(path, allow_wal=True), "scratch": str(tmp_path)}
        assert (job["stamp"]["wal"][2] == 0) == truncate
        with pytest.raises(ValueError, match="UNPINNABLE_SIDECARS"):
            checker.check_store({**job, "allow_pinned_wal": False})
        before = digests(tmp_path)
        with monkeypatch.context() as patch:
            patch.setattr(checker.sqlite3, "connect", connect_readonly)
            patch.setattr(checker, "_wal_index", source_wal_index)
            result = checker.check_store(job)
        assert result["page_count"] == expected_pages
        if not truncate:
            assert result["page_count"] * result["page_size"] > path.stat().st_size
        assert digests(tmp_path) == before
    # Close/restart checkpoints the frames and invalidates the old pin.
    with pytest.raises(ValueError, match="FILE_CHANGED"):
        checker.check_store(job)
    assert checker.check_store(job_for(path))["integrity_check"] == ["ok"]


def test_parallel_checker_subprocess_reads_pinned_wal(tmp_path):
    path = tmp_path / "example.sqlite3"
    with closing(sqlite3.connect(path)) as writer:
        make_wal_store(writer)
        before = digests(tmp_path)
        rows, _ = checker.run_close_integrity_v1(
            [path], workers=2, cut=job_for(path)["cut"], code={"head": "a" * 40},
            check_budget=budget, allow_pinned_wal=True, scratch_root=tmp_path,
        )
        result = rows[path]
        assert result["wal_present"] and result["shm_present"]
        assert result["quick_check"] == result["integrity_check"] == "ok"
        assert result["page_count"] * result["page_size"] > path.stat().st_size
        assert result["wal_index"] == checker._wal_index(path)
        assert digests(tmp_path) == before
        assert not list(tmp_path.glob(".close-integrity-*"))


@pytest.mark.parametrize("damage_offset", (8, 16, 24), ids=("salt", "checksum", "payload"))
def test_pinned_wal_rejects_damaged_committed_frame_with_unchanged_page_count(tmp_path, damage_offset):
    path = tmp_path / "example.sqlite3"
    with closing(sqlite3.connect(path)) as writer:
        make_wal_store(writer)
        original_pages = writer.execute("PRAGMA page_count").fetchone()[0]
        original_frame = checker._wal_index(path)[2]
        with writer.blobopen("example", "blob", 1) as blob:
            blob.write(b"x")
        writer.commit()
        last_frame = checker._wal_index(path)[2]
        assert last_frame > original_frame
        assert writer.execute("PRAGMA page_count").fetchone()[0] == original_pages
        page_size = writer.execute("PRAGMA page_size").fetchone()[0]
        # A dropped final commit could leave SQLite with a healthy, same-size DB.
        with Path(f"{path}-wal").open("r+b") as wal:
            wal.seek(32 + (last_frame - 1) * (24 + page_size) + damage_offset)
            original = wal.read(1)
            wal.seek(-1, 1)
            wal.write(bytes([original[0] ^ 1]))
        job = {**job_for(path, allow_wal=True), "scratch": str(tmp_path)}
        with pytest.raises(ValueError, match="WAL_SNAPSHOT_MISMATCH"):
            checker.check_store(job)


def test_pinned_wal_fails_closed_across_filesystems(tmp_path, monkeypatch):
    path = tmp_path / "example.sqlite3"

    def cross_device_link(source, destination):
        raise OSError(errno.EXDEV, "cross-device link")

    with closing(sqlite3.connect(path)) as writer:
        make_wal_store(writer)
        job = {**job_for(path, allow_wal=True), "scratch": str(tmp_path)}
        monkeypatch.setattr(checker.os, "link", cross_device_link)
        with pytest.raises(OSError) as exc:
            checker.check_store(job)
        assert exc.value.errno == errno.EXDEV


def test_checker_startup_cleans_only_scratch_with_dead_owners(tmp_path, monkeypatch):
    created_at = 1800000000.5
    owners = {"live": 101, "reused": 102, "missing": 103, "unknown": 104, "zombie": 105}
    directories = {name: tmp_path / f".close-integrity-{pid}-{created_at}-abcdefgh"
                   for name, pid in owners.items()}
    unowned = tmp_path / ".close-integrity-abcdefgh"
    for directory in (*directories.values(), unowned):
        (directory / "work").mkdir(parents=True)
        (directory / "work/pinned.sqlite3").touch()

    def process(pid=None):
        if pid == owners["missing"]:
            raise checker.psutil.NoSuchProcess(pid)
        if pid == owners["unknown"]:
            raise checker.psutil.AccessDenied(pid)
        return SimpleNamespace(
            create_time=lambda: created_at + (2 if pid == owners["reused"] else 0),
            status=lambda: checker.psutil.STATUS_ZOMBIE if pid == owners["zombie"] else checker.psutil.STATUS_RUNNING,
        )

    monkeypatch.setattr(checker.psutil, "Process", process)
    checker.run_close_integrity_v1(
        [], workers=2, cut={}, code={}, check_budget=budget, allow_pinned_wal=False, scratch_root=tmp_path,
    )
    assert set(tmp_path.iterdir()) == {directories["live"], directories["unknown"], unowned}


@pytest.mark.parametrize("failure", ("timeout", "crash", "missing", "corrupt", "bad_header", "other_cut", "mutation"))
def test_worker_result_fails_closed(tmp_path, monkeypatch, failure):
    path = tmp_path / "example.sqlite3"
    make_store(path)

    def fake_run(command, **kwargs):
        assert kwargs["timeout"] <= 30
        assert "-I" in command
        job = json.loads(kwargs["input"])
        if failure == "timeout":
            raise subprocess.TimeoutExpired(command, kwargs["timeout"])
        if failure == "crash":
            raise subprocess.CalledProcessError(1, command)
        if failure == "missing":
            return SimpleNamespace(stdout="")
        result = checker.check_store(job)
        if failure == "corrupt":
            result["integrity_check"] = ["damaged page", "another problem"]
        if failure == "bad_header":
            result["header"] = "x" * 200
        if failure == "other_cut":
            result["job"]["cut"]["rowid"] = 999
        if failure == "mutation":
            with closing(sqlite3.connect(path)) as writer:
                writer.execute("UPDATE example SET name='mutated'")
                writer.commit()
        return SimpleNamespace(stdout=json.dumps(result))

    monkeypatch.setattr(checker.subprocess, "run", fake_run)
    with pytest.raises((RuntimeError, ValueError, TimeoutError), match="CLOSE_SQLITE_"):
        checker.run_close_integrity_v1(
            [path], workers=2, cut=job_for(path)["cut"], code={"head": "a" * 40},
            check_budget=budget, allow_pinned_wal=False,
        )


def test_physical_corruption_is_rejected(tmp_path):
    path = tmp_path / "example.sqlite3"
    make_store(path)
    with path.open("r+b") as output:
        output.write(b"wrong sqlite header")
    with pytest.raises(ValueError, match="HEADER_INVALID"):
        checker.check_store(job_for(path))


def test_worker_rejects_stale_coordinator_identity():
    process = checker.psutil.Process()
    with pytest.raises(RuntimeError, match="PARENT_CHANGED"):
        checker._watch_parent(process.pid, process.create_time() - 1, checker.time.monotonic() + 1)


@pytest.mark.parametrize("failure", (
    "seed", "ledger", "absent", "stale", "other_code", "other_campaign", "wal", "restart", "forged",
))
def test_replay_seed_reuse_requires_matching_derived_files_and_attestation(tmp_path, failure):
    campaign = object.__new__(ProspectiveCalibrationCampaignV1)
    campaign._rolling_root = lambda chain: tmp_path / chain
    root = campaign._rolling_root("solana")
    ledger = root / "ledger/shadow-decisions.sqlite3"
    ledger.parent.mkdir(parents=True)
    make_store(ledger)
    state = root / "state/runtime.sqlite3"
    state.parent.mkdir()
    make_store(state)
    (root / "signal-replay-prefix.json").write_text("{}", encoding="ascii")
    anchor = {"campaign_id": "fixture", "code": {"head": "a" * 40}}
    prefix = {"verified_position": 1, "verified_signal_digest": "signal"}
    record = {**prefix, "verified_sequence": 1, "head_entry_hash": "head", "last_status": "MATCH"}
    proof = {"segments": [{"position": 1, "digest": "segment"}], "head": prefix, "sequence": 1,
             "entry_hash": "head", "seed": replay_seed_v1(root, budget)}
    record["close_replay_proof"] = seal_proof(anchor, proof)
    campaign._rolling_proof_heads = {("solana", "replay"): record["close_replay_proof"]["digest"]}
    before = replay_seed_v1(root, budget)
    assert campaign._checked_replay_proof("solana", record, anchor, budget) == proof
    assert replay_seed_v1(root, budget) == before
    if failure in ("seed", "ledger", "restart"):
        path = ledger if failure != "seed" else state
        with closing(sqlite3.connect(path)) as db:
            if failure == "restart":
                db.execute("INSERT INTO example VALUES ('partial segment')")
            else:
                db.execute("UPDATE example SET name='forged'")
            db.commit()
    elif failure == "wal":
        Path(f"{state}-wal").touch()
    elif failure == "absent":
        del record["close_replay_proof"]
    elif failure == "stale":
        record["last_status"] = "TIMEOUT"
    elif failure == "other_campaign":
        anchor = {**anchor, "campaign_id": "different"}
    elif failure == "forged":
        record["close_replay_proof"] = seal_proof(anchor, {**proof, "segments": [{"position": 1, "digest": "forged"}]})
    else:
        anchor = {**anchor, "code": {"head": "b" * 40}}
    assert campaign._checked_replay_proof("solana", record, anchor, budget) is None


def test_frozen_policy_preserves_default_and_cannot_be_overridden_on_resume(tmp_path):
    paths = CampaignPathsV1.create("test-close-policy", tmp_path)
    assert "close_integrity_workers" not in CampaignPolicyV1().to_dict()
    policy = CampaignPolicyV1(close_integrity_workers=4, close_reuse_rolling_proofs=True)
    contract = campaign_contract_v1(
        paths, policy, code_head="a" * 40, created_at_utc="2026-01-01T00:00:00.000000Z",
    )
    assert _policy_from_contract(contract) == policy
    with pytest.raises(ValueError):
        CampaignPolicyV1(close_integrity_workers=True)
    with pytest.raises(SystemExit):
        _parser().parse_args(["resume-close", "--campaign-id", paths.campaign_id, "--close-integrity-workers", "1"])


def test_series_index_keeps_failed_tranche_and_binds_limits_and_policy():
    digest = "a" * 64
    manifest = TrancheSeriesManifestV1(
        "series", digest, (("solana", digest),), "b" * 40, digest, digest, digest,
    )
    t0, t1, t2, t3 = (f"2026-01-0{i}T00:00:00.000000Z" for i in range(1, 5))
    closed = TrancheSealV1(manifest.digest, 1, "one", t0, t1, None, "CLOSED", digest, digest)
    failed = TrancheSealV1(manifest.digest, 2, "two", t1, t2, closed.digest, "FAILED", digest,
                           failure_reason="cut coverage missing")
    next_closed = TrancheSealV1(manifest.digest, 3, "three", t2, t3, failed.digest, "CLOSED", digest, digest)
    validate_tranche_index_v1(manifest, (closed, failed, next_closed))
    with pytest.raises(ValueError, match="does not extend"):
        validate_tranche_index_v1(manifest, (closed, next_closed))
    with pytest.raises(ValueError, match="does not extend"):
        validate_tranche_index_v1(manifest, (closed, replace(failed, campaign_id="one")))
    with pytest.raises(ValueError, match="does not extend"):
        validate_tranche_index_v1(manifest, (closed, replace(failed, start_utc=t0, stop_utc=t1)))
    with pytest.raises(ValueError):
        replace(closed, offline_match_digest=None)
    with pytest.raises(ValueError, match="invalid tranche boundaries"):
        replace(closed, stop_utc=t2)
    limits = GapLimitsV1(60, 600, 3600, 168 * 3600)
    assert manifest.gap_limits is None and limits.approval_digest is None
    with pytest.raises(ValueError, match="does not extend"):
        validate_tranche_index_v1(replace(manifest, gap_limits=limits), (closed,))

def test_post_freeze_source_change_blocks_close(tmp_path):
    from test_prospective_calibration_campaign_v1 import _finalization_campaign

    campaign, paths = _finalization_campaign(tmp_path)
    campaign.policy = replace(campaign.policy, close_reuse_rolling_proofs=True)
    campaign.strict_evidence = False
    campaign.bridges = {}
    campaign.capture_workers = {}
    database = paths.market_db
    database.parent.mkdir(parents=True)
    make_store(database)
    campaign._drain_pipeline = lambda **_: {"capture": {}}
    campaign._checkpoint = lambda **_: {
        "durable_counts": {"feature_snapshots_pending": 0},
        "temporal_audit": {"violations": 0},
        "identity_audit": {"failures": 0, "duplicate_final_snapshots": 0},
    }
    campaign._close_pipeline = lambda **_: None
    campaign._freeze_replay_tails = lambda **_: ({}, {})

    def mutate(*args, **kwargs):
        with closing(sqlite3.connect(database)) as db:
            db.execute("UPDATE example SET name='post-freeze mutation'")
            db.commit()
        return {}

    campaign._replay = mutate
    campaign._final_sqlite_cleanup = lambda **_: pytest.fail("mutated close passed replay")
    with pytest.raises(RuntimeError, match="CHANGED_AFTER_FREEZE"):
        campaign._run_finalization([])
    report = json.loads((paths.root / "reports/finalization-budget.json").read_text(encoding="utf-8"))
    assert report["status"] == "FAILED"
    assert report["phases"][-1]["phase"] == "REPLAY"


@pytest.mark.parametrize("barrier", ("checkpoint", "cleanup"))
def test_worker_results_bind_both_barriers_and_every_store(tmp_path, monkeypatch, barrier):
    paths = [tmp_path / f"example-{index}.sqlite3" for index in range(3)]
    for path in paths:
        make_store(path)
    before = digests(tmp_path)

    def in_process_worker(*args, **kwargs):
        return SimpleNamespace(stdout=json.dumps(checker.check_store(json.loads(kwargs["input"]))))

    monkeypatch.setattr(checker.subprocess, "run", in_process_worker)
    cut = {"barrier": barrier, "frontiers_digest": "a" * 64}
    rows, _ = checker.run_close_integrity_v1(
        paths, workers=2, cut=cut, code={"head": "b" * 40}, check_budget=budget, allow_pinned_wal=False,
    )
    assert set(rows) == set(paths)
    assert all(row["job"]["cut"] == cut and row["integrity_check"] == "ok" for row in rows.values())
    assert digests(tmp_path) == before
