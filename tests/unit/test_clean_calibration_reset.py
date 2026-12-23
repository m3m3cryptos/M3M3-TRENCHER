"""Safety-contract tests for the Clean Calibration Reset tool."""
from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sqlite3
import time

import pytest

from m3m3.storage.schema import ensure_canonical_schema

from scripts.maintenance.clean_calibration_reset import (
    CONFIRMATION, ResetSafetyError, _process_matches_claim,
    PlanEntry, apply_plan, audit_required_campaign_dependencies, build_plan,
    detect_active_writers, main,
    reconcile_stale_sqlite_sidecars,
)


def _repo(tmp_path: Path) -> Path:
    repo = tmp_path / "repo"
    (repo / "data/runtime").mkdir(parents=True)
    connection = sqlite3.connect(repo / "data/trenches.db")
    try:
        ensure_canonical_schema(connection, code_head="test-fixture")
    finally:
        connection.close()
    subprocess.run(["git", "init", "-q"], cwd=repo, check=True)
    marker = repo / ".gitignore"
    marker.write_text("data/\n", encoding="utf-8")
    subprocess.run(["git", "add", "-f", ".gitignore"], cwd=repo, check=True)
    subprocess.run([
        "git", "-c", "user.name=M3M3 Tests",
        "-c", "user.email=tests@example.invalid", "commit", "-qm", "fixture",
    ], cwd=repo, check=True)
    return repo


def _pass_report(repo: Path) -> Path:
    path = repo / "v6_8_13-pass.json"
    path.write_text(json.dumps({"version": "V6.8.13", "verdict": "PASS"}),
                    encoding="utf-8")
    return path


def _no_writers(_plan):
    return []


def test_default_dry_run_does_not_delete(tmp_path, capsys):
    repo = _repo(tmp_path)
    database = repo / "data/runtime/campaign.sqlite3"
    database.write_bytes(b"runtime")
    assert main(["--repo-root", str(repo)]) == 0
    assert database.read_bytes() == b"runtime"
    assert "mode=DRY-RUN" in capsys.readouterr().out


def test_allowlist_prevents_outside_root_deletion(tmp_path):
    repo = _repo(tmp_path)
    outside = repo / "do-not-delete.sqlite3"
    outside.write_bytes(b"source")
    plan = build_plan(repo)
    assert all(entry.path != "do-not-delete.sqlite3" for entry in plan.entries)
    assert outside.exists()


def test_symlink_path_traversal_is_blocked(tmp_path):
    repo = _repo(tmp_path)
    outside = tmp_path / "outside.sqlite3"
    outside.write_bytes(b"external")
    link = repo / "data/runtime/escape.sqlite3"
    try:
        link.symlink_to(outside)
    except OSError as exc:
        pytest.skip(f"symlink creation unavailable: {exc}")
    plan = build_plan(repo)
    assert any("symlink" in blocker for blocker in plan.blockers)
    assert outside.read_bytes() == b"external"


def test_archive_phase_finishes_before_delete_phase(tmp_path):
    repo = _repo(tmp_path)
    report = repo / "data/shadow/calibration_campaign/v1/run/reports/finalization.json"
    database = repo / "data/runtime/runtime.sqlite3"
    report.parent.mkdir(parents=True)
    report.write_text('{"result":"PASS"}', encoding="utf-8")
    database.write_bytes(b"db")
    events = []
    plan = build_plan(repo)
    apply_plan(
        plan, confirmation=CONFIRMATION, validation_report=_pass_report(repo),
        active_writer_check=_no_writers,
        event_hook=lambda phase, path: events.append((phase, path.name)),
    )
    assert events[0] == ("archive", "finalization.json")
    first_delete = next(index for index, event in enumerate(events)
                        if event[0] == "delete")
    assert first_delete > 0
    assert not report.exists()
    assert not database.exists()


def test_manifest_records_hash_action_and_result(tmp_path):
    repo = _repo(tmp_path)
    report = repo / "data/shadow/calibration_campaign/v1/run/reports/final-report.json"
    report.parent.mkdir(parents=True)
    report.write_text('{"verdict":"PASS"}', encoding="utf-8")
    manifest_path = apply_plan(
        build_plan(repo), confirmation=CONFIRMATION,
        validation_report=_pass_report(repo), active_writer_check=_no_writers,
    )
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert manifest["status"] == "complete"
    entry = next(item for item in manifest["entries"]
                 if item["path"].endswith("final-report.json"))
    assert entry["action"] == "archive_then_delete"
    assert len(entry["sha256"]) == 64
    assert entry["result"] == "archived_and_deleted"


def test_tracked_file_protection(tmp_path):
    repo = _repo(tmp_path)
    target = repo / "data/runtime/state.json"
    target.write_text("{}", encoding="utf-8")
    subprocess.run(["git", "add", "-f", "data/runtime/state.json"],
                   cwd=repo, check=True)
    plan = build_plan(repo)
    assert any("tracked reset target" in blocker for blocker in plan.blockers)
    entry = next(item for item in plan.entries
                 if item.path.endswith("state.json"))
    assert entry.action == "blocked"


def test_unexpected_json_is_preserved(tmp_path):
    repo = _repo(tmp_path)
    unexpected = repo / "data/runtime/user-curated.json"
    unexpected.write_text('{"keep":true}', encoding="utf-8")
    plan = build_plan(repo)
    assert all(entry.path != "data/runtime/user-curated.json"
               for entry in plan.entries)
    assert any(entry.path == "data/runtime/user-curated.json"
               for entry in plan.preserved)


def test_required_acquisition_database_is_protected_from_reset(tmp_path):
    repo = _repo(tmp_path)
    database = repo / "data/trenches.db"
    original = database.read_bytes()
    plan = build_plan(repo)
    assert all(entry.path != "data/trenches.db"
               for entry in plan.destructive_entries)
    preserved = next(entry for entry in plan.preserved
                     if entry.path == "data/trenches.db")
    assert preserved.category == "required-acquisition-source"
    apply_plan(
        plan, confirmation=CONFIRMATION,
        validation_report=_pass_report(repo), active_writer_check=_no_writers,
    )
    assert database.read_bytes() == original


def test_required_acquisition_sidecars_are_never_runtime_deletion_targets(tmp_path):
    repo = _repo(tmp_path)
    wal = repo / "data/trenches.db-wal"
    shm = repo / "data/trenches.db-shm"
    wal.write_bytes(b"forensic-wal")
    shm.write_bytes(b"forensic-shm")
    plan = build_plan(repo)
    destructive = {entry.path for entry in plan.destructive_entries}
    assert "data/trenches.db-wal" not in destructive
    assert "data/trenches.db-shm" not in destructive
    assert wal.exists() and shm.exists()


def test_reset_fails_closed_when_required_dependency_is_missing(tmp_path):
    repo = _repo(tmp_path)
    (repo / "data/trenches.db").unlink()
    audit = audit_required_campaign_dependencies(repo)
    assert audit["status"] == "FAIL"
    assert audit["missing_dependencies"] == ["data/trenches.db"]
    plan = build_plan(repo)
    assert "data/trenches.db" in plan.blockers


def test_apply_rejects_plan_targeting_required_dependency(tmp_path):
    repo = _repo(tmp_path)
    plan = build_plan(repo)
    database = repo / "data/trenches.db"
    plan.entries.append(PlanEntry(
        "data/trenches.db", "delete", "injected", "regression guard",
        database.stat().st_size,
    ))
    with pytest.raises(ResetSafetyError, match="targeted for deletion"):
        apply_plan(
            plan, confirmation=CONFIRMATION,
            validation_report=_pass_report(repo), active_writer_check=_no_writers,
        )
    assert database.exists()


def test_apply_rejects_plan_targeting_required_database_sidecar(tmp_path):
    repo = _repo(tmp_path)
    sidecar = repo / "data/trenches.db-wal"
    sidecar.write_bytes(b"preserve")
    plan = build_plan(repo)
    plan.entries.append(PlanEntry(
        "data/trenches.db-wal", "delete", "injected", "regression guard",
        sidecar.stat().st_size,
    ))
    with pytest.raises(ResetSafetyError, match="targeted for deletion"):
        apply_plan(
            plan, confirmation=CONFIRMATION,
            validation_report=_pass_report(repo), active_writer_check=_no_writers,
        )
    assert sidecar.exists()


def test_apply_requires_exact_confirmation(tmp_path):
    repo = _repo(tmp_path)
    target = repo / "data/runtime/state.json"
    target.write_text("{}", encoding="utf-8")
    with pytest.raises(ResetSafetyError, match="requires --confirm"):
        apply_plan(
            build_plan(repo), confirmation="yes",
            validation_report=_pass_report(repo),
            active_writer_check=_no_writers,
        )
    assert target.exists()


def test_apply_requires_v6813_pass_report(tmp_path):
    repo = _repo(tmp_path)
    target = repo / "data/runtime/state.json"
    target.write_text("{}", encoding="utf-8")
    report = repo / "not-pass.json"
    report.write_text('{"version":"V6.8.13","verdict":"FAIL"}',
                      encoding="utf-8")
    with pytest.raises(ResetSafetyError, match="PASS verdict"):
        apply_plan(
            build_plan(repo), confirmation=CONFIRMATION,
            validation_report=report, active_writer_check=_no_writers,
        )
    assert target.exists()


def test_reused_pid_without_matching_creation_or_campaign_does_not_block(tmp_path):
    repo = _repo(tmp_path)
    state = repo / "data/runtime/campaign-state.json"
    state.write_text(json.dumps({
        "writer_pid": os.getpid(),
        "campaign_id": "historical-campaign",
        "started_at_utc": "2020-01-01T00:00:00Z",
        "state": "RUNNING",
    }), encoding="utf-8")
    assert detect_active_writers(build_plan(repo)) == []
    assert state.exists()


def test_matching_pid_creation_and_campaign_metadata_blocks():
    class Process:
        def create_time(self):
            return time.time()

        def cmdline(self):
            return ["python", "-m", "campaign", "active-run"]

    started_at = __import__("datetime").datetime.fromtimestamp(
        time.time(), tz=__import__("datetime").timezone.utc,
    ).isoformat().replace("+00:00", "Z")
    assert _process_matches_claim(Process(), {
        "started_at": started_at,
        "identity": "active-run",
        "state": "RUNNING",
        "command": ["python", "-m", "campaign"],
    }) is True
    assert _process_matches_claim(Process(), {
        "started_at": "2020-01-01T00:00:00Z",
        "identity": "active-run",
        "state": "RUNNING",
        "command": ["python", "-m", "campaign"],
    }) is False


def test_acceptance_provenance_is_archived_before_delete(tmp_path):
    repo = _repo(tmp_path)
    campaign = repo / "data/shadow/calibration_campaign/v1/run"
    prospective = repo / "data/shadow/prospective_evidence/v6_8_3a/run/reports"
    paths = (
        campaign / "contract.json",
        campaign / "lifecycle.json",
        campaign / "reports/final-cleanup.json",
        campaign / "reports/drain-progress.jsonl",
        campaign / "reports/final-drain-timeout.json",
        prospective / "data-sufficiency-report.json",
    )
    for path in paths:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("{}\n", encoding="utf-8")
    plan = build_plan(repo)
    entries = {entry.path: entry for entry in plan.entries}
    for path in paths:
        entry = entries[path.relative_to(repo).as_posix()]
        assert entry.action == "archive_then_delete"
        assert entry.sha256 is not None
        assert entry.archive_path is not None


def test_stale_sqlite_sidecars_are_integrity_checked_and_removed(tmp_path):
    repo = _repo(tmp_path)
    database = repo / "data/runtime/state.sqlite3"
    with __import__("sqlite3").connect(database) as connection:
        connection.execute("CREATE TABLE evidence(id INTEGER PRIMARY KEY)")
        connection.execute("INSERT INTO evidence VALUES(1)")
    Path(f"{database}-wal").write_bytes(b"")
    Path(f"{database}-shm").write_bytes(b"")
    report_path = repo / "data/archive/remediation.json"
    result = reconcile_stale_sqlite_sidecars(
        build_plan(repo), report_path=report_path,
        active_writer_check=_no_writers,
    )
    report = json.loads(result.read_text(encoding="utf-8"))
    assert report["status"] == "COMPLETE"
    assert report["sidecar_count_before"] == 2
    assert report["databases"][0]["quick_check"] == "ok"
    assert report["databases"][0]["integrity_check"] == "ok"
    assert not Path(f"{database}-wal").exists()
    assert not Path(f"{database}-shm").exists()
