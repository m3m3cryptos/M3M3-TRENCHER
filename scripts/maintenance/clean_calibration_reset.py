#!/usr/bin/env python3
"""Safely plan or perform the pre-campaign Clean Calibration Reset."""
from __future__ import annotations

import argparse
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import tempfile
import time
from typing import Callable, Iterable

from m3m3.storage.schema import CANONICAL_REQUIRED_COLUMNS

CONFIRMATION = "CLEAN_CALIBRATION_RESET"
SCHEMA = "m3m3-clean-calibration-reset/v1"

# Explicit generated namespaces. Classification below is also contractual:
# membership in one of these roots alone is never enough to delete a file.
OPERATIONAL_ROOTS = {
    "runtime": "runtime-state",
    "prospective": "prospective-runtime",
    "shadow/continuous_collection": "collection-runtime",
    "shadow/calibration_campaign": "campaign-runtime",
    "shadow/calibration_dataset": "active-dataset",
    "shadow/calibration_readiness": "calibration-report",
    "shadow/decision_inputs": "decision-intake-runtime",
    "shadow/decision_runtime": "decision-runtime",
    "shadow/feature_evidence": "feature-runtime",
    "shadow/outcome_observation": "outcome-runtime",
    "shadow/prospective_evidence": "prospective-evidence-runtime",
    "shadow/v6_8_3b": "source-runtime",
    "shadow/v6_6_2": "legacy-shadow-runtime",
    "shadow/v6_6_3": "legacy-shadow-runtime",
    "shadow/v6_6_4": "legacy-shadow-runtime",
    "replay": "replay-runtime",
    "dataset": "generated-dataset",
    "training": "generated-dataset",
    "features": "generated-dataset",
    "normalized": "generated-dataset",
    "scored": "generated-dataset",
    "signals": "generated-dataset",
    "validation": "generated-report",
    "performance": "generated-report",
    "backtest": "generated-report",
    "db_backups": "legacy-db-backup",
}
PRESERVED_ROOTS = {
    "archive", "raw", "examples", "schemas", "research",
    "prospective/sources", "shadow/continuous_evidence",
    "shadow/prospective_sources",
}
DB_SUFFIXES = (
    ".db", ".db-shm", ".db-wal", ".sqlite", ".sqlite-shm",
    ".sqlite-wal", ".sqlite3", ".sqlite3-shm", ".sqlite3-wal",
)
EPHEMERAL_SUFFIXES = (".jsonl", ".log", ".pid", ".stop", ".lock", ".tmp")
DATASET_SUFFIXES = (".csv", ".parquet", ".feather", ".joblib", ".pkl", ".pickle")
KNOWN_JSON_NAMES = {
    "campaign-state.json", "campaign_state.json", "contract.json",
    "lifecycle.json", "manager.json", "shadow_supervisor.json",
    "state.json", "telemetry.json", "latest.json", "bundle.json",
}
JSON_CONTEXTS = {"reports", "checkpoints", "process", "control", "manifests"}
JSON_TOKENS = (
    "-report", "_report", "manifest", "checkpoint", "finalization",
    "drain-status", "dataset-quality", "readiness-report",
)
FORENSIC_EXACT = {
    "final-drain-forensic.json", "final-drain-comparison-20261025.json",
    "final-drain-timeout.json", "final-cleanup.json",
    "drain-progress.jsonl", "replay-first-divergence.json",
    "replay-timeout-forensic.json", "finalization-budget-forensic.json",
    "data-sufficiency-report.json", "identity-audit.json",
    "temporal-audit.json", "duplicate-audit.json",
}
FORENSIC_TOKENS = (
    "acceptance", "finalization", "final-report", "final-cleanup",
    "final-drain", "drain-progress", "replay", "data-sufficiency",
    "identity-audit", "temporal-audit", "duplicate-audit",
)
CAMPAIGN_PROVENANCE_NAMES = {"contract.json", "lifecycle.json"}
ROOT_RUNTIME_NAMES = {
    "orchestrator_v3_1_state.json", "orchestrator_v3_2_state.json",
    "orchestrator_v3_3_state.json",
}

# Canonical read-only inputs consumed by prospective acquisition.  These files
# are data sources, not resettable campaign/runtime state.  Sidecars are also
# protected: their presence is a safety condition to investigate, never a
# reason to classify the source database for deletion.
REQUIRED_ACQUISITION_DATABASES = {
    "data/trenches.db": CANONICAL_REQUIRED_COLUMNS,
}
PROTECTED_SOURCE_RELATIVES = {
    "trenches.db", "trenches.db-wal", "trenches.db-shm",
}


class ResetSafetyError(RuntimeError):
    """A fail-closed reset safety gate was not satisfied."""


@dataclass
class PlanEntry:
    path: str
    action: str
    category: str
    reason: str
    size: int
    sha256: str | None = None
    archive_path: str | None = None
    result: str = "planned"


@dataclass
class ResetPlan:
    repository_root: str
    data_root: str
    archive_root: str
    generated_at_utc: str
    git_sha: str
    entries: list[PlanEntry] = field(default_factory=list)
    preserved: list[PlanEntry] = field(default_factory=list)
    blockers: list[str] = field(default_factory=list)

    @property
    def destructive_entries(self) -> list[PlanEntry]:
        return [entry for entry in self.entries
                if entry.action in {"delete", "archive_then_delete"}]


def _utc_stamp() -> tuple[str, str]:
    now = datetime.now(timezone.utc)
    return (now.isoformat(timespec="seconds").replace("+00:00", "Z"),
            now.strftime("%Y%m%dT%H%M%SZ"))


def _within(path: Path, root: Path) -> bool:
    try:
        path.relative_to(root)
        return True
    except ValueError:
        return False


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _git(repo: Path, *args: str) -> str:
    try:
        result = subprocess.run(
            ["git", *args], cwd=repo, check=True, capture_output=True,
            timeout=20,
        )
    except (OSError, subprocess.SubprocessError):
        return "UNKNOWN"
    return result.stdout.decode("utf-8", errors="strict").strip()


def _tracked_paths(repo: Path) -> set[str]:
    try:
        result = subprocess.run(
            ["git", "ls-files", "-z", "--", "data"], cwd=repo,
            check=True, capture_output=True, timeout=20,
        )
    except (OSError, subprocess.SubprocessError):
        return set()
    return {item.decode().replace("\\", "/")
            for item in result.stdout.split(b"\0") if item}


def _root_category(relative: Path) -> tuple[str, str] | None:
    value = relative.as_posix()
    if value.lower() in PROTECTED_SOURCE_RELATIVES:
        return ("preserved", "required-read-only-acquisition-source")
    if len(relative.parts) == 1 and relative.name.lower() in ROOT_RUNTIME_NAMES:
        return ("legacy-runtime", "explicit-root-runtime-file")
    for root in sorted(PRESERVED_ROOTS, key=len, reverse=True):
        if value == root or value.startswith(root + "/"):
            return ("preserved", f"protected-root:{root}")
    for root, category in sorted(
            OPERATIONAL_ROOTS.items(), key=lambda item: len(item[0]),
            reverse=True):
        if value == root or value.startswith(root + "/"):
            return (category, f"operational-root:{root}")
    return None


def _is_forensic(relative: Path) -> bool:
    name = relative.name.lower()
    parts = {part.lower() for part in relative.parts}
    if (name in CAMPAIGN_PROVENANCE_NAMES and
            "calibration_campaign" in parts):
        return True
    if name in FORENSIC_EXACT:
        return True
    if relative.suffix.lower() not in {".json", ".jsonl"}:
        return False
    if any(token in name for token in FORENSIC_TOKENS):
        return "reports" in parts or "calibration_campaign" in parts
    in_test_run = any("smoke" in part.lower() or "endurance" in part.lower()
                      for part in relative.parts)
    return in_test_run and "reports" in parts and "report" in name


def _json_is_contractual(relative: Path, category: str) -> bool:
    name = relative.name.lower()
    parts = {part.lower() for part in relative.parts}
    if (name in KNOWN_JSON_NAMES or name in ROOT_RUNTIME_NAMES or
            parts.intersection(JSON_CONTEXTS)):
        return True
    if any(token in name for token in JSON_TOKENS):
        return True
    return category in {"active-dataset", "generated-dataset",
                        "calibration-report", "generated-report"} and (
        "dataset" in name or "labels" in name or "report" in name or
        "manifest" in name or name.startswith("latest_"))


def _classify(relative: Path) -> tuple[str, str, str] | None:
    root = _root_category(relative)
    if root is None or root[0] == "preserved":
        return None
    category, root_reason = root
    name = relative.name.lower()
    suffix = relative.suffix.lower()
    if _is_forensic(relative):
        return ("archive_then_delete", "forensic-evidence",
                f"selected-forensic-report;{root_reason}")
    if name.endswith(DB_SUFFIXES):
        return ("delete", category, f"contractual-database;{root_reason}")
    if name.endswith(EPHEMERAL_SUFFIXES):
        return ("delete", category, f"contractual-runtime-state;{root_reason}")
    if suffix == ".json" and _json_is_contractual(relative, category):
        return ("delete", category, f"contractual-json;{root_reason}")
    if category in {"active-dataset", "generated-dataset"} and suffix in DATASET_SUFFIXES:
        return ("delete", category, f"generated-dataset-file;{root_reason}")
    return None


def audit_required_campaign_dependencies(
        repo_root: str | Path) -> dict[str, object]:
    """Audit immutable filesystem inputs required by campaign acquisition.

    The audit intentionally uses the same ``mode=ro`` URI contract as campaign
    acquisition. It is safe to call during dry-run and immediately before
    destructive apply.
    """
    repo = Path(repo_root).resolve()
    data = (repo / "data").resolve()
    dependencies: list[dict[str, object]] = []
    missing: list[str] = []
    invalid: list[str] = []
    for repo_relative, required_schema in REQUIRED_ACQUISITION_DATABASES.items():
        required_tables = tuple(required_schema)
        path = (repo / repo_relative).resolve()
        row: dict[str, object] = {
            "path": repo_relative,
            "role": "canonical-read-only-acquisition-source",
            "required_tables": list(required_tables),
            "exists": path.is_file(),
            "read_only_open": False,
            "quick_check": None,
            "integrity_check": None,
            "tables": [],
            "missing_tables": list(required_tables),
            "missing_columns": {},
            "reset_classification": None,
        }
        if not _within(path, data) or path.is_symlink():
            invalid.append(f"unsafe required dependency:{repo_relative}")
            dependencies.append(row)
            continue
        if not path.is_file():
            missing.append(repo_relative)
            dependencies.append(row)
            continue
        try:
            row["size"] = path.stat().st_size
            row["sha256"] = _sha256(path)
            uri = path.as_uri() + "?mode=ro"
            connection = sqlite3.connect(uri, uri=True)
            try:
                row["read_only_open"] = True
                row["quick_check"] = connection.execute(
                    "PRAGMA quick_check").fetchone()[0]
                row["integrity_check"] = connection.execute(
                    "PRAGMA integrity_check").fetchone()[0]
                tables = sorted(item[0] for item in connection.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"))
                columns = {
                    table: {item[1] for item in connection.execute(
                        f'PRAGMA table_info("{table}")')}
                    for table in required_tables if table in tables
                }
            finally:
                connection.close()
            row["tables"] = tables
            row["missing_tables"] = sorted(set(required_tables) - set(tables))
            row["missing_columns"] = {
                table: sorted(required - columns.get(table, set()))
                for table, required in required_schema.items()
                if table in tables and required - columns.get(table, set())
            }
            relative_to_data = path.relative_to(data)
            classified = _classify(relative_to_data)
            row["reset_classification"] = (
                list(classified) if classified is not None else None)
            if (row["quick_check"] != "ok" or
                    row["integrity_check"] != "ok" or
                    row["missing_tables"] or row["missing_columns"] or
                    classified is not None):
                invalid.append(f"invalid required dependency:{repo_relative}")
        except (OSError, sqlite3.Error) as exc:
            row["error"] = f"{type(exc).__name__}: {exc}"
            invalid.append(f"unreadable required dependency:{repo_relative}")
        dependencies.append(row)
    return {
        "status": "PASS" if not missing and not invalid else "FAIL",
        "missing_dependencies": missing,
        "invalid_dependencies": invalid,
        "dependencies": dependencies,
    }


def build_plan(repo_root: str | Path,
               archive_root: str | Path | None = None) -> ResetPlan:
    repo = Path(repo_root).resolve()
    data = (repo / "data").resolve()
    if not data.is_dir() or not (repo / ".git").exists():
        raise ResetSafetyError("repository root must contain .git and data/")
    generated_at, stamp = _utc_stamp()
    archive = Path(archive_root).resolve() if archive_root else (
        data / "archive" / "v6_8_13_validation" / stamp)
    archive_relative = archive.relative_to(data) if _within(archive, data) else None
    archive_category = (_root_category(archive_relative)
                        if archive_relative is not None else None)
    if (archive == data or
            (archive_category is not None and archive_category[0] != "preserved")):
        raise ResetSafetyError("archive root cannot be an operational runtime root")
    plan = ResetPlan(
        str(repo), str(data), str(archive), generated_at,
        _git(repo, "rev-parse", "HEAD") or "UNKNOWN",
    )
    dependency_audit = audit_required_campaign_dependencies(repo)
    if dependency_audit["status"] != "PASS":
        plan.blockers.extend(dependency_audit["missing_dependencies"])
        plan.blockers.extend(dependency_audit["invalid_dependencies"])
    tracked = _tracked_paths(repo)
    for current, directories, files in os.walk(data, followlinks=False):
        current_path = Path(current)
        kept = []
        for name in sorted(directories):
            child = current_path / name
            relative = child.relative_to(data)
            if child.is_symlink():
                root = _root_category(relative)
                if root is not None and root[0] != "preserved":
                    plan.blockers.append(
                        f"symlink inside managed data tree:{relative.as_posix()}")
                continue
            kept.append(name)
        directories[:] = kept
        for name in sorted(files):
            path = current_path / name
            relative = path.relative_to(data)
            root = _root_category(relative)
            if path.is_symlink():
                if root is not None and root[0] != "preserved":
                    plan.blockers.append(
                        f"symlink target refused:{relative.as_posix()}")
                continue
            classified = _classify(relative)
            size = path.stat().st_size
            repo_relative = path.relative_to(repo).as_posix()
            if classified is None:
                if repo_relative in REQUIRED_ACQUISITION_DATABASES:
                    plan.preserved.append(PlanEntry(
                        repo_relative, "preserve", "required-acquisition-source",
                        "canonical read-only campaign dependency", size,
                        _sha256(path),
                    ))
                    continue
                if (root is not None and root[0] != "preserved" and
                        path.suffix.lower() == ".json"):
                    plan.preserved.append(PlanEntry(
                        repo_relative, "preserve", "unclassified-json",
                        "JSON is not named by a runtime contract", size,
                    ))
                continue
            action, category, reason = classified
            digest = _sha256(path) if action == "archive_then_delete" else None
            entry = PlanEntry(repo_relative, action, category, reason, size, digest)
            if action == "archive_then_delete":
                entry.archive_path = str(archive / relative)
            if repo_relative in tracked:
                entry.action = "blocked"
                entry.result = "tracked-file-protected"
                plan.blockers.append(f"tracked reset target:{repo_relative}")
            plan.entries.append(entry)
    plan.entries.sort(key=lambda entry: entry.path)
    plan.preserved.sort(key=lambda entry: entry.path)
    plan.blockers = sorted(set(plan.blockers))
    return plan


def _walk_json(value: object) -> Iterable[tuple[str, object]]:
    if isinstance(value, dict):
        for key, child in value.items():
            yield str(key).lower(), child
            yield from _walk_json(child)
    elif isinstance(value, list):
        for child in value:
            yield from _walk_json(child)


def _parse_utc_timestamp(value: object) -> datetime | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _pid_claims(value: object) -> Iterable[dict[str, object]]:
    """Yield process claims with the metadata needed to reject PID reuse."""
    if isinstance(value, dict):
        pid_keys = ("pid", "process_id", "manager_pid", "writer_pid",
                    "supervisor_pid")
        started_at = next((value.get(key) for key in (
            "started_at_utc", "started_at", "created_at_utc",
            "created_at",
        ) if value.get(key)), None)
        identity = next((value.get(key) for key in (
            "campaign_id", "run_id", "campaign", "run",
        ) if value.get(key)), None)
        state = next((value.get(key) for key in (
            "state", "status", "lifecycle_state",
        ) if value.get(key)), None)
        command = value.get("command")
        for key in pid_keys:
            if key in value:
                yield {
                    "pid": value.get(key), "pid_key": key,
                    "started_at": started_at, "identity": identity,
                    "state": state, "command": command,
                }
        for child in value.values():
            yield from _pid_claims(child)
    elif isinstance(value, list):
        for child in value:
            yield from _pid_claims(child)


def _process_matches_claim(process: object, claim: dict[str, object]) -> bool:
    """Require temporal and semantic process identity, never PID alone."""
    terminal_states = {
        "CLOSED", "COMPLETE", "FAILED", "STOPPED", "TERMINATED",
        "EXITED", "CANCELLED", "CANCELED",
    }
    if str(claim.get("state") or "").upper() in terminal_states:
        return False
    expected_started = _parse_utc_timestamp(claim.get("started_at"))
    try:
        actual_started = datetime.fromtimestamp(
            float(process.create_time()), tz=timezone.utc,
        )
    except (AttributeError, OSError, TypeError, ValueError):
        actual_started = None
    time_matches = (
        expected_started is not None and actual_started is not None and
        abs((actual_started - expected_started).total_seconds()) <= 30.0
    )
    try:
        actual_command = " ".join(process.cmdline()).lower()
    except Exception:  # psutil errors are deliberately treated as unavailable metadata.
        actual_command = ""
    identity = str(claim.get("identity") or "").lower()
    identity_matches = bool(identity and identity in actual_command)
    expected_command = claim.get("command")
    if isinstance(expected_command, (list, tuple)):
        expected_tokens = [str(token).lower() for token in expected_command
                           if str(token).strip()]
    elif isinstance(expected_command, str):
        expected_tokens = expected_command.lower().split()
    else:
        expected_tokens = []
    command_matches = bool(
        actual_command and expected_tokens and
        all(token in actual_command for token in expected_tokens[:4])
    )
    return time_matches and (identity_matches or command_matches)


def validate_pass_report(path: str | Path, repo_root: str | Path) -> None:
    report = Path(path).resolve()
    repo = Path(repo_root).resolve()
    if not report.is_file() or not _within(report, repo):
        raise ResetSafetyError(
            "PASS report must be an existing file inside the repository")
    try:
        value = json.loads(report.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ResetSafetyError(f"invalid PASS report:{exc}") from exc
    fields = list(_walk_json(value))
    pass_keys = {"status", "verdict", "result", "outcome", "acceptance"}
    has_pass = any(key in pass_keys and str(child).upper() == "PASS"
                   for key, child in fields)
    serialized = json.dumps(value, sort_keys=True).lower()
    has_version = any(token in serialized
                      for token in ("v6.8.13", "v6_8_13", "6.8.13"))
    if not (has_pass and has_version):
        raise ResetSafetyError(
            "report must explicitly identify V6.8.13 and a PASS verdict")


def detect_active_writers(plan: ResetPlan) -> list[str]:
    repository = Path(plan.repository_root)
    findings = []
    try:
        import psutil
    except ImportError:
        return ["psutil unavailable; writer/open-file detection cannot fail closed"]
    for entry in plan.destructive_entries:
        path = repository / entry.path
        if path.suffix.lower() != ".json" or not path.is_file():
            continue
        try:
            value = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        for claim in _pid_claims(value):
            try:
                pid = int(claim["pid"])
                if pid <= 0 or not psutil.pid_exists(pid):
                    continue
                process = psutil.Process(pid)
                if (process.status() != psutil.STATUS_ZOMBIE and
                        _process_matches_claim(process, claim)):
                    findings.append(
                        f"matching live PID {pid} referenced by {entry.path}")
            except (TypeError, ValueError, psutil.Error, OSError):
                pass
    targets = {(repository / entry.path).resolve()
               for entry in plan.destructive_entries}
    for process in psutil.process_iter(["pid", "open_files"]):
        if process.pid == os.getpid():
            continue
        try:
            for opened in process.info.get("open_files") or ():
                if Path(opened.path).resolve() in targets:
                    findings.append(
                        f"open target {opened.path} held by PID {process.pid}")
        except (psutil.AccessDenied, psutil.NoSuchProcess, OSError):
            continue
    return sorted(set(findings))


def reconcile_stale_sqlite_sidecars(
    plan: ResetPlan, *, report_path: str | Path,
    active_writer_check: Callable[[ResetPlan], list[str]] = detect_active_writers,
) -> Path:
    """Checkpoint verified SQLite databases and remove only stale sidecars.

    This is maintenance remediation, not reset application: database files and
    every non-sidecar artifact remain in place.
    """
    if plan.blockers:
        raise ResetSafetyError("plan has blockers: " + "; ".join(plan.blockers))
    writers = active_writer_check(plan)
    if writers:
        raise ResetSafetyError(
            "active campaign/writer detected: " + "; ".join(writers))
    repository = Path(plan.repository_root).resolve()
    data = Path(plan.data_root).resolve()
    tracked = _tracked_paths(repository)
    sidecars = sorted({
        (repository / entry.path).resolve()
        for entry in plan.destructive_entries
        if entry.path.lower().endswith(("-wal", "-shm"))
    })
    databases = sorted({
        Path(str(sidecar).removesuffix("-wal").removesuffix("-shm"))
        for sidecar in sidecars
    })
    for sidecar in sidecars:
        if not _within(sidecar, data) or sidecar.is_symlink():
            raise ResetSafetyError(f"sidecar escaped data root:{sidecar}")
    for database in databases:
        relative = database.relative_to(repository).as_posix()
        if (not _within(database, data) or database.is_symlink() or
                not database.is_file()):
            raise ResetSafetyError(f"invalid sidecar database:{database}")
        if relative in tracked:
            raise ResetSafetyError(f"sidecar database is tracked:{relative}")

    started = time.perf_counter()
    rows = []
    failure: BaseException | None = None
    for database in databases:
        database_started = time.perf_counter()
        present_before = [
            str(candidate) for candidate in (
                Path(f"{database}-wal"), Path(f"{database}-shm"),
            ) if candidate.exists()
        ]
        row = {
            "database": database.relative_to(repository).as_posix(),
            "database_size": database.stat().st_size,
            "sidecars_before": present_before,
            "wal_checkpoint": None,
            "quick_check": None,
            "integrity_check": None,
            "journal_mode": None,
            "sidecars_after": None,
            "status": "RUNNING",
        }
        try:
            connection = sqlite3.connect(database, timeout=30)
            try:
                connection.execute("PRAGMA busy_timeout=30000")
                checkpoint = connection.execute(
                    "PRAGMA wal_checkpoint(TRUNCATE)"
                ).fetchone()
                row["wal_checkpoint"] = list(checkpoint or ())
                if checkpoint and int(checkpoint[0]) != 0:
                    raise ResetSafetyError(
                        f"busy WAL checkpoint:{database}:{checkpoint}")
                row["quick_check"] = connection.execute(
                    "PRAGMA quick_check"
                ).fetchone()[0]
                row["integrity_check"] = connection.execute(
                    "PRAGMA integrity_check"
                ).fetchone()[0]
                if row["quick_check"] != "ok" or row["integrity_check"] != "ok":
                    raise ResetSafetyError(
                        f"SQLite integrity failure:{database}")
                row["journal_mode"] = connection.execute(
                    "PRAGMA journal_mode=DELETE"
                ).fetchone()[0]
            finally:
                connection.close()
            for candidate in (Path(f"{database}-wal"), Path(f"{database}-shm")):
                if candidate.exists():
                    candidate.unlink()
            row["sidecars_after"] = [
                str(candidate) for candidate in (
                    Path(f"{database}-wal"), Path(f"{database}-shm"),
                ) if candidate.exists()
            ]
            if row["sidecars_after"]:
                raise ResetSafetyError(
                    f"residual SQLite sidecars:{database}")
            row["status"] = "CLEAN"
        except BaseException as exc:
            row["status"] = "FAILED"
            row["error"] = f"{type(exc).__name__}:{exc}"
            failure = exc
        finally:
            row["elapsed_seconds"] = round(
                time.perf_counter() - database_started, 6,
            )
            rows.append(row)
        if failure is not None:
            break

    report = {
        "schema": "m3m3-stale-sqlite-sidecar-remediation/v1",
        "status": "FAILED" if failure else "COMPLETE",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(
            timespec="seconds").replace("+00:00", "Z"),
        "git_sha": plan.git_sha,
        "database_count": len(databases),
        "sidecar_count_before": len(sidecars),
        "processed_database_count": len(rows),
        "elapsed_seconds": round(time.perf_counter() - started, 6),
        "databases": rows,
    }
    destination = Path(report_path).resolve()
    if not _within(destination, data):
        raise ResetSafetyError("sidecar report must remain inside data root")
    _write_json_atomic(destination, report)
    if failure is not None:
        raise ResetSafetyError(
            f"sidecar remediation failed; report={destination}") from failure
    return destination


def _write_json_atomic(path: Path, value: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary = tempfile.mkstemp(
        prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as stream:
            json.dump(value, stream, sort_keys=True, indent=2)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    finally:
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass


def _manifest(plan: ResetPlan, status: str) -> dict[str, object]:
    return {
        "schema": SCHEMA, "status": status,
        "generated_at_utc": plan.generated_at_utc,
        "completed_at_utc": datetime.now(timezone.utc).isoformat(
            timespec="seconds").replace("+00:00", "Z"),
        "git_sha": plan.git_sha, "repository_root": plan.repository_root,
        "data_root": plan.data_root, "archive_root": plan.archive_root,
        "entries": [asdict(entry) for entry in plan.entries],
        "preserved_unknown": [asdict(entry) for entry in plan.preserved],
        "blockers": plan.blockers,
    }


def apply_plan(
    plan: ResetPlan, *, confirmation: str,
    validation_report: str | Path,
    active_writer_check: Callable[[ResetPlan], list[str]] = detect_active_writers,
    event_hook: Callable[[str, Path], None] | None = None,
) -> Path:
    if confirmation != CONFIRMATION:
        raise ResetSafetyError(f"apply requires --confirm {CONFIRMATION}")
    validate_pass_report(validation_report, plan.repository_root)
    if (len(plan.git_sha) != 40 or
            any(character not in "0123456789abcdef"
                for character in plan.git_sha.lower())):
        raise ResetSafetyError("apply requires a resolved Git HEAD")
    if plan.blockers:
        raise ResetSafetyError("plan has blockers: " + "; ".join(plan.blockers))
    writers = active_writer_check(plan)
    if writers:
        raise ResetSafetyError(
            "active campaign/writer detected: " + "; ".join(writers))
    repository = Path(plan.repository_root).resolve()
    data = Path(plan.data_root).resolve()
    archive = Path(plan.archive_root).resolve()
    dependency_audit = audit_required_campaign_dependencies(repository)
    if dependency_audit["status"] != "PASS":
        failures = (dependency_audit["missing_dependencies"] +
                    dependency_audit["invalid_dependencies"])
        raise ResetSafetyError(
            "required campaign dependency audit failed: " + "; ".join(failures))
    protected = set(REQUIRED_ACQUISITION_DATABASES) | {
        f"data/{name}" for name in PROTECTED_SOURCE_RELATIVES
    }
    destructive = {entry.path for entry in plan.destructive_entries}
    overlap = sorted(protected.intersection(destructive))
    if overlap:
        raise ResetSafetyError(
            "required campaign dependency targeted for deletion: " +
            "; ".join(overlap))
    currently_tracked = _tracked_paths(repository)
    for entry in plan.destructive_entries:
        source = (repository / entry.path).resolve()
        if not _within(source, data) or source.is_symlink():
            raise ResetSafetyError(f"target escaped data root:{entry.path}")
        if entry.path in currently_tracked:
            raise ResetSafetyError(f"target became tracked:{entry.path}")
        if not source.is_file() or source.stat().st_size != entry.size:
            raise ResetSafetyError(f"target changed after planning:{entry.path}")

    # Complete and verify every archive copy before deleting any source.
    for entry in plan.destructive_entries:
        if entry.action != "archive_then_delete":
            continue
        source = repository / entry.path
        destination = Path(entry.archive_path or "")
        destination.parent.mkdir(parents=True, exist_ok=True)
        if destination.exists():
            if not destination.is_file() or _sha256(destination) != entry.sha256:
                raise ResetSafetyError(
                    f"archive destination already exists with different content:{destination}")
        else:
            shutil.copy2(source, destination)
        if _sha256(destination) != (entry.sha256 or _sha256(source)):
            raise ResetSafetyError(f"archive verification failed:{entry.path}")
        entry.result = "archived"
        if event_hook:
            event_hook("archive", source)

    manifest_path = archive / "reset-manifest.json"
    status = "complete"
    try:
        for entry in plan.destructive_entries:
            source = repository / entry.path
            if not source.exists():
                entry.result = "missing-before-delete"
                continue
            source.unlink()
            entry.result = ("archived_and_deleted"
                            if entry.action == "archive_then_delete"
                            else "deleted")
            if event_hook:
                event_hook("delete", source)
    except Exception:
        status = "partial_failure"
        raise
    finally:
        _write_json_atomic(manifest_path, _manifest(plan, status))
    return manifest_path


def _print_plan(plan: ResetPlan) -> None:
    print(f"mode=DRY-RUN git_sha={plan.git_sha}")
    print(f"archive_root={plan.archive_root}")
    for entry in plan.entries:
        print(f"{entry.action:19} {entry.category:28} {entry.path} "
              f"[{entry.reason}]")
    for entry in plan.preserved:
        print(f"{'preserve':19} {entry.category:28} {entry.path} "
              f"[{entry.reason}]")
    for blocker in plan.blockers:
        print(f"BLOCKER {blocker}")
    print(f"summary targets={len(plan.destructive_entries)} "
          f"archive={sum(e.action == 'archive_then_delete' for e in plan.entries)} "
          f"preserved_unknown={len(plan.preserved)} "
          f"blockers={len(plan.blockers)}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo-root", type=Path,
                        default=Path(__file__).resolve().parents[2])
    parser.add_argument("--archive-root", type=Path)
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--confirm", default="")
    parser.add_argument("--validated-pass-report", type=Path)
    args = parser.parse_args(argv)
    try:
        plan = build_plan(args.repo_root, args.archive_root)
        _print_plan(plan)
        if not args.apply:
            return 2 if plan.blockers else 0
        if args.validated_pass_report is None:
            raise ResetSafetyError("--apply requires --validated-pass-report")
        manifest = apply_plan(
            plan, confirmation=args.confirm,
            validation_report=args.validated_pass_report,
        )
        print(f"APPLY complete; manifest={manifest}")
        return 0
    except ResetSafetyError as exc:
        print(f"RESET REFUSED: {exc}")
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
