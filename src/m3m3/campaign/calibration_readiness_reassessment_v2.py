"""Read-only V6.8.12 calibration-readiness reassessment CLI."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import tempfile
from typing import Any, Mapping

from m3m3.decision.calibration_dataset_contract_v1 import CalibrationDatasetRowV1
from m3m3.decision.calibration_readiness_contract_v2 import (
    CALIBRATION_READINESS_AUDIT_SCHEMA_V2,
    CalibrationReadinessReportV2,
)
from m3m3.decision.calibration_readiness_v2 import build_calibration_readiness_report_v2
from m3m3.decision.signal_contract_v1 import canonical_digest, canonical_json
from m3m3.events.feature_evidence_v1 import FeatureEvidenceSnapshotV1
from m3m3.core.atomic_replace_v1 import replace_with_retry


DATASET_FILES = ("manifest.json", "audit-report.json", "dataset.jsonl")
EVIDENCE_FILES = ("feature-evidence.sqlite3", "source-history.sqlite3", "report.json")


def _load_json(path: Path) -> Mapping[str, Any]:
    value = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(value, dict):
        raise ValueError(f"JSON object required:{path}")
    return value


def _load_optional_json(path: Path | None) -> Mapping[str, Any]:
    if path is None or not path.is_file():
        return {}
    try:
        return _load_json(path)
    except (OSError, ValueError, json.JSONDecodeError):
        return {"optional_input_status": "CORRUPT_IGNORED", "path": path.as_posix()}


def _load_rows(path: Path) -> tuple[CalibrationDatasetRowV1, ...]:
    rows = []
    with path.open("r", encoding="utf-8", newline="") as handle:
        for line_number, line in enumerate(handle, 1):
            if not line.strip():
                raise ValueError(f"blank dataset JSONL line:{line_number}")
            try:
                rows.append(CalibrationDatasetRowV1.from_dict(json.loads(line)))
            except (KeyError, TypeError, ValueError, json.JSONDecodeError) as exc:
                raise ValueError(f"invalid dataset row:{line_number}") from exc
    return tuple(rows)


def _readonly_connection(path: Path) -> sqlite3.Connection:
    connection = sqlite3.connect(f"file:{path.resolve().as_posix()}?mode=ro", uri=True)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA query_only=ON")
    return connection


def _sqlite_check(path: Path) -> dict[str, str]:
    with _readonly_connection(path) as connection:
        return {
            "quick_check": str(connection.execute("PRAGMA quick_check").fetchone()[0]),
            "integrity_check": str(connection.execute("PRAGMA integrity_check").fetchone()[0]),
            "query_only": str(connection.execute("PRAGMA query_only").fetchone()[0]),
        }


def _load_snapshots(path: Path) -> tuple[FeatureEvidenceSnapshotV1, ...]:
    with _readonly_connection(path) as connection:
        rows = connection.execute(
            """SELECT payload_json FROM feature_evidence_snapshot_v1
                 ORDER BY evaluated_at_utc,acquisition_id,component_name,availability,snapshot_id"""
        )
        return tuple(FeatureEvidenceSnapshotV1.from_dict(json.loads(row[0])) for row in rows)


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _source_snapshot(paths: tuple[Path, ...]) -> dict[str, str]:
    return {path.resolve().as_posix(): _sha256(path) for path in paths if path.is_file()}


def _atomic_write(path: Path, payload: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as handle:
            handle.write(payload)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        replace_with_retry(temporary, path)
    except BaseException:
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass
        raise


def _require_campaign_certification(evidence: Path) -> None:
    """Resolve canonical campaign evidence even when the CLI receives a relative path."""
    root = evidence.resolve()
    if tuple(part.lower() for part in root.parts[-5:-1]) != ("data", "shadow", "feature_evidence", "v6_8_13"):
        return
    from m3m3.campaign import close_certification_v1 as certification
    from m3m3.campaign.prospective_calibration_campaign_v1 import CampaignPathsV1, _contract_chains

    paths = CampaignPathsV1.create(root.name, root.parents[4])
    if not paths.root.exists():
        return  # Standalone evidence without a campaign.
    contract = _load_json(paths.contract)
    lifecycle = _load_json(paths.lifecycle)
    if not isinstance(contract.get("policy"), dict):
        raise ValueError(certification.FAILED)
    if contract["policy"].get("close_certification") or "certification" in lifecycle:
        certification.require_reassessment(paths.root, contract, lifecycle, _contract_chains(contract))


def build_readiness_reassessment_artifact_v2(
    dataset_root: str | Path, evidence_root: str | Path, output_path: str | Path, *,
    baseline_report_path: str | Path | None = None,
    pre_gmgn_report_path: str | Path | None = None,
    generated_at_utc: str | None = None,
) -> CalibrationReadinessReportV2:
    dataset = Path(dataset_root)
    evidence = Path(evidence_root)
    _require_campaign_certification(evidence)
    required = tuple(dataset / name for name in DATASET_FILES) + tuple(evidence / name for name in EVIDENCE_FILES)
    missing = [path.as_posix() for path in required if not path.is_file()]
    if missing:
        raise ValueError(f"readiness source files missing:{','.join(missing)}")
    baseline_path = None if baseline_report_path is None else Path(baseline_report_path)
    previous_path = None if pre_gmgn_report_path is None else Path(pre_gmgn_report_path)
    source_paths = required + tuple(path for path in (baseline_path, previous_path) if path is not None and path.is_file())
    before = _source_snapshot(source_paths)
    manifest = _load_json(dataset / "manifest.json")
    audit = _load_json(dataset / "audit-report.json")
    rows = _load_rows(dataset / "dataset.jsonl")
    snapshots = _load_snapshots(evidence / "feature-evidence.sqlite3")
    acquisition_report = _load_json(evidence / "report.json")
    baseline = _load_optional_json(baseline_path)
    previous = _load_optional_json(previous_path)
    integrity = {
        "dataset_audit_status": audit.get("status"),
        "dataset_audit_errors": int(audit.get("error_count", 0)),
        "feature_evidence_sqlite": _sqlite_check(evidence / "feature-evidence.sqlite3"),
        "source_history_sqlite": _sqlite_check(evidence / "source-history.sqlite3"),
        "source_hashes": dict(sorted(before.items())),
        "source_mutation": False,
    }
    report = build_calibration_readiness_report_v2(
        rows, manifest=manifest, audit=audit, baseline_report=baseline,
        evidence_snapshots=snapshots, acquisition_report=acquisition_report,
        pre_gmgn_report=previous,
        source_roots={
            "historical_dataset": dataset.as_posix(),
            "latest_prospective_evidence": evidence.as_posix(),
            "historical_readiness": "" if baseline_path is None else baseline_path.as_posix(),
            "pre_gmgn_evidence": "" if previous_path is None else previous_path.as_posix(),
        },
        source_integrity=integrity, generated_at_utc=generated_at_utc,
    )
    _atomic_write(Path(output_path), report.to_json())
    after = _source_snapshot(source_paths)
    if after != before:
        raise RuntimeError("SOURCE_CHANGED_DURING_READINESS_REASSESSMENT")
    return report


def audit_calibration_readiness_report_v2(path: str | Path) -> dict[str, Any]:
    report = CalibrationReadinessReportV2(_load_json(Path(path)))
    payload = report.to_dict()
    errors: list[str] = []
    if payload["acceptance_policy"]["policy_digest"] != canonical_digest({
        key: value for key, value in payload["acceptance_policy"].items()
        if key != "policy_digest"
    }):
        errors.append("POLICY_DIGEST_INVALID")
    if payload["readiness"]["blockers"] != sorted(set(payload["readiness"]["blockers"])):
        errors.append("BLOCKER_ORDER_INVALID")
    if payload["temporal_audit"]["eligible_unsafe_rows"]:
        errors.append("ELIGIBLE_TEMPORAL_UNSAFE_ROWS")
    return {
        "schema_version": CALIBRATION_READINESS_AUDIT_SCHEMA_V2,
        "status": "VALID" if not errors else "INVALID",
        "errors": sorted(errors), "error_count": len(errors),
        "report_digest": report.report_digest,
        "verdict": report.verdict.value,
    }


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="calibration-readiness-reassessment")
    subparsers = parser.add_subparsers(dest="command", required=True)
    build = subparsers.add_parser("build")
    build.add_argument("--dataset-root", type=Path, required=True)
    build.add_argument("--evidence-root", type=Path, required=True)
    build.add_argument("--baseline-report", type=Path)
    build.add_argument("--pre-gmgn-report", type=Path)
    build.add_argument("--generated-at-utc")
    build.add_argument("--output", type=Path, required=True)
    audit = subparsers.add_parser("audit")
    audit.add_argument("--report", type=Path, required=True)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        if args.command == "audit":
            result = audit_calibration_readiness_report_v2(args.report)
            print(canonical_json(result))
            return 0 if result["status"] == "VALID" else 2
        report = build_readiness_reassessment_artifact_v2(
            args.dataset_root, args.evidence_root, args.output,
            baseline_report_path=args.baseline_report,
            pre_gmgn_report_path=args.pre_gmgn_report,
            generated_at_utc=args.generated_at_utc,
        )
        payload = report.to_dict()
        print(canonical_json({
            "status": "COMPLETE", "verdict": report.verdict.value,
            "blockers": payload["readiness"]["blockers"],
            "report_digest": report.report_digest, "output": str(args.output),
        }))
        return 0
    except (OSError, ValueError, RuntimeError, sqlite3.Error, json.JSONDecodeError) as exc:
        print(canonical_json({"status": "ERROR", "error": str(exc)}))
        return 2


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())


__all__ = [
    "audit_calibration_readiness_report_v2",
    "build_readiness_reassessment_artifact_v2", "main",
]
