"""Read-only CLI for deterministic V6.8.4 calibration-readiness reports."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import tempfile
from typing import Any, Mapping

from m3m3.decision.calibration_dataset_contract_v1 import CalibrationDatasetRowV1
from m3m3.decision.calibration_readiness_contract_v1 import (
    CALIBRATION_READINESS_AUDIT_SCHEMA_V1,
    CALIBRATION_READINESS_REPORT_SCHEMA_V1,
    CalibrationReadinessBlockerV1,
    CalibrationReadinessPolicyV1,
    CalibrationReadinessReportV1,
)
from m3m3.decision.calibration_readiness_v1 import (
    build_calibration_readiness_report_v1,
)
from m3m3.decision.signal_contract_v1 import canonical_digest, canonical_json
from m3m3.core.atomic_replace_v1 import replace_with_retry


REQUIRED_DATASET_FILES = ("manifest.json", "audit-report.json", "dataset.jsonl")
FATAL_BLOCKERS = frozenset({
    CalibrationReadinessBlockerV1.INTEGRITY_FATAL.value,
    CalibrationReadinessBlockerV1.LEAKAGE_DETECTED.value,
    CalibrationReadinessBlockerV1.DUPLICATE_IDENTITIES.value,
})


def _load_json(path: Path) -> Mapping[str, Any]:
    value = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(value, dict):
        raise ValueError(f"JSON object required:{path}")
    return value


def _load_rows(path: Path) -> tuple[CalibrationDatasetRowV1, ...]:
    rows: list[CalibrationDatasetRowV1] = []
    with path.open("r", encoding="utf-8", newline="") as handle:
        for line_number, line in enumerate(handle, 1):
            if not line.strip():
                raise ValueError(f"blank dataset JSONL line:{line_number}")
            try:
                value = json.loads(line)
                rows.append(CalibrationDatasetRowV1.from_dict(value))
            except (KeyError, TypeError, ValueError, json.JSONDecodeError) as exc:
                raise ValueError(f"invalid dataset row:{line_number}") from exc
    return tuple(rows)


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _source_snapshot(root: Path) -> dict[str, str]:
    return {name: _sha256(root / name) for name in REQUIRED_DATASET_FILES}


def _atomic_write(path: Path, payload: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary = tempfile.mkstemp(
        prefix=f".{path.name}.", suffix=".tmp", dir=path.parent,
    )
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


def build_readiness_artifact_v1(
    dataset_root: str | Path, output_path: str | Path, *,
    capability_metadata_path: str | Path | None = None,
    policy: CalibrationReadinessPolicyV1 | None = None,
) -> CalibrationReadinessReportV1:
    root = Path(dataset_root)
    missing = [name for name in REQUIRED_DATASET_FILES if not (root / name).is_file()]
    if missing:
        raise ValueError(f"calibration dataset files missing:{','.join(missing)}")
    before = _source_snapshot(root)
    manifest = _load_json(root / "manifest.json")
    audit = _load_json(root / "audit-report.json")
    capabilities = (
        None if capability_metadata_path is None
        else _load_json(Path(capability_metadata_path))
    )
    rows = _load_rows(root / "dataset.jsonl")
    report = build_calibration_readiness_report_v1(
        rows, manifest=manifest, audit=audit, policy=policy,
        capability_metadata=capabilities,
    )
    _atomic_write(Path(output_path), report.to_json())
    after = _source_snapshot(root)
    if after != before:
        raise RuntimeError("SOURCE_CHANGED_DURING_READINESS_BUILD")
    return report


def audit_calibration_readiness_report_v1(path: str | Path) -> dict[str, Any]:
    report = CalibrationReadinessReportV1(_load_json(Path(path)))
    payload = report.to_dict()
    required_dashboard = {
        "readiness", "dataset", "feature", "decision", "risk", "outcome",
        "provider", "outliers", "temporal_integrity", "simulation",
    }
    errors: list[str] = []
    if set(payload.get("dashboard", {})) != required_dashboard:
        errors.append("DASHBOARD_READ_MODEL_SCHEMA_INVALID")
    if payload.get("acceptance_policy", {}).get("policy_digest") != canonical_digest({
        key: value for key, value in payload.get("acceptance_policy", {}).items()
        if key != "policy_digest"
    }):
        errors.append("POLICY_DIGEST_INVALID")
    blockers = payload.get("readiness", {}).get("blockers", [])
    if blockers != sorted(set(blockers)):
        errors.append("BLOCKER_ORDER_INVALID")
    return {
        "schema_version": CALIBRATION_READINESS_AUDIT_SCHEMA_V1,
        "status": "VALID" if not errors else "INVALID",
        "error_count": len(errors),
        "errors": sorted(errors),
        "report_schema_version": CALIBRATION_READINESS_REPORT_SCHEMA_V1,
        "report_digest": report.report_digest,
        "verdict": report.verdict.value,
    }


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="calibration-readiness-report")
    subparsers = parser.add_subparsers(dest="command", required=True)
    for command in ("build", "report"):
        build = subparsers.add_parser(command)
        build.add_argument("--dataset-root", type=Path, required=True)
        build.add_argument("--output", type=Path, required=True)
        build.add_argument(
            "--metadata", "--capability-metadata", dest="capability_metadata",
            type=Path, help="Optional read-only provider and paper-capability metadata JSON",
        )
    audit = subparsers.add_parser("audit")
    audit.add_argument("--report", type=Path, required=True)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    try:
        if args.command == "audit":
            result = audit_calibration_readiness_report_v1(args.report)
            print(canonical_json(result))
            return 0 if result["status"] == "VALID" else 2
        report = build_readiness_artifact_v1(
            args.dataset_root, args.output,
            capability_metadata_path=args.capability_metadata,
        )
        print(canonical_json({
            "status": "COMPLETE", "report_digest": report.report_digest,
            "verdict": report.verdict.value,
            "blockers": report.to_dict()["readiness"]["blockers"],
            "output": str(args.output),
        }))
        blockers = set(report.to_dict()["readiness"]["blockers"])
        return 2 if blockers & FATAL_BLOCKERS else 0
    except (OSError, ValueError, RuntimeError, json.JSONDecodeError) as exc:
        print(canonical_json({"status": "ERROR", "error": str(exc)}))
        return 2


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())


__all__ = [
    "audit_calibration_readiness_report_v1", "build_readiness_artifact_v1", "main",
]
