"""Bounded, offline V6.8.3 calibration dataset builder.

This command reads an immutable shadow decision ledger and an outcome store.
It never invokes a provider, decision gate, risk gate, execution path, or LLM.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import time
from typing import Any, Iterable, Mapping

from m3m3.decision.calibration_dataset_contract_v1 import (
    CALIBRATION_DATASET_ROW_SCHEMA_V1,
    CalibrationDatasetBuildPolicyV1,
    CalibrationDatasetContradictionCodeV1,
    CalibrationDatasetContradictionV1,
)
from m3m3.decision.calibration_dataset_v1 import (
    audit_calibration_dataset_v1, build_calibration_dataset_row_v1,
    calibration_dataset_quality_report_v1, resolve_non_superseded_outcome_v1,
    validate_decision_outcome_join_v1,
)
from m3m3.decision.outcome_observation_contract_v1 import OutcomeObservationV1, WATCH_TARGET_SOURCES_V1
from m3m3.decision.shadow_decision_ledger_contract_v1 import GENESIS_HASH_V1
from m3m3.decision.signal_contract_v1 import canonical_digest, canonical_utc
from m3m3.storage.sqlite_file_evidence import file_fingerprint
from m3m3.storage.calibration_dataset_v1 import CalibrationDatasetStoreV1
from m3m3.storage.outcome_observation_v1 import OutcomeObservationReaderV1
from m3m3.storage.shadow_decision_ledger_v1 import ShadowDecisionLedgerReaderV1
from m3m3.core.atomic_replace_v1 import replace_with_retry


EXECUTION_ENABLED = False
SHADOW_ONLY = True
CALIBRATION_DATASET_MANIFEST_SCHEMA_V1 = "m3m3-calibration-dataset-manifest/v1"


class CalibrationDatasetCrashInjectionV1(RuntimeError):
    """Test-only interruption at a named recoverable checkpoint."""


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace(
        "+00:00", "Z"
    )


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[3]


def _within(path: Path, parent: Path) -> bool:
    try:
        path.relative_to(parent)
        return True
    except ValueError:
        return False


def validate_calibration_dataset_root_v1(
    path: str | Path, *, allow_test_root: bool = False,
) -> Path:
    root = Path(path).resolve()
    if allow_test_root:
        if root == Path(root.anchor):
            raise ValueError("test calibration dataset root cannot be a filesystem root")
        return root
    allowed = (
        _repo_root() / "data" / "shadow" / "calibration_dataset" / "v6_8_3"
    ).resolve()
    if root.parent != allowed or not _within(root, allowed):
        raise ValueError("calibration dataset root requires a v6_8_3 build-id subdirectory")
    if root.exists() and not root.is_dir():
        raise ValueError("calibration dataset root must be a directory")
    return root


@dataclass(frozen=True)
class CalibrationDatasetPathsV1:
    root: Path
    sqlite: Path
    jsonl: Path
    manifest: Path
    quality_report: Path
    audit_report: Path

    @classmethod
    def from_root(cls, root: Path) -> "CalibrationDatasetPathsV1":
        return cls(
            root, root / "dataset.sqlite3", root / "dataset.jsonl",
            root / "manifest.json", root / "quality-report.json",
            root / "audit-report.json",
        )


@dataclass(frozen=True)
class CalibrationDatasetBuildConfigV1:
    decision_root: Path
    outcome_root: Path
    output_root: Path
    code_head: str
    created_at_utc: str
    policy: CalibrationDatasetBuildPolicyV1 = field(
        default_factory=CalibrationDatasetBuildPolicyV1
    )
    allow_source_growth: bool = False

    def __post_init__(self) -> None:
        object.__setattr__(self, "decision_root", Path(self.decision_root).resolve())
        object.__setattr__(self, "outcome_root", Path(self.outcome_root).resolve())
        object.__setattr__(self, "output_root", Path(self.output_root).resolve())
        if not isinstance(self.code_head, str) or len(self.code_head) != 40 or any(
            value not in "0123456789abcdef" for value in self.code_head
        ):
            raise ValueError("code_head must be a lowercase Git SHA-1")
        object.__setattr__(self, "created_at_utc", canonical_utc(self.created_at_utc))
        if not isinstance(self.policy, CalibrationDatasetBuildPolicyV1):
            raise ValueError("validated calibration dataset policy required")
        if type(self.allow_source_growth) is not bool:
            raise ValueError("allow_source_growth must be boolean")


def _resolve_sources(config: CalibrationDatasetBuildConfigV1) -> tuple[Path, Path, Path]:
    ledger = (
        config.decision_root
        if config.decision_root.is_file()
        else config.decision_root / "ledger" / "shadow-decisions.sqlite3"
    )
    policy_metadata = (
        config.decision_root.parent.parent / "process" / "start.json"
        if config.decision_root.is_file()
        else config.decision_root / "process" / "start.json"
    )
    outcomes = (
        config.outcome_root
        if config.outcome_root.is_file()
        else config.outcome_root / "state" / "outcomes.sqlite3"
    )
    for name, path in (
        ("decision ledger", ledger), ("frozen policy metadata", policy_metadata),
        ("outcome store", outcomes),
    ):
        if not path.is_file():
            raise ValueError(f"{name} is missing: {path}")
    return ledger.resolve(), policy_metadata.resolve(), outcomes.resolve()


def _file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        while block := stream.read(1024 * 1024):
            digest.update(block)
    return digest.hexdigest()


def _atomic_json(path: Path, value: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.tmp")
    temporary.unlink(missing_ok=True)
    try:
        temporary.write_text(
            json.dumps(
                value, sort_keys=True, indent=2, ensure_ascii=True,
                allow_nan=False,
            ) + "\n",
            encoding="utf-8",
        )
        replace_with_retry(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def _export_jsonl(
    path: Path, rows: Iterable, *, failpoint: str | None = None,
) -> float:
    started = time.perf_counter_ns()
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.tmp")
    temporary.unlink(missing_ok=True)
    try:
        with temporary.open("w", encoding="utf-8", newline="\n") as stream:
            for index, row in enumerate(rows):
                stream.write(row.to_json() + "\n")
                if failpoint == "DURING_EXPORT" and index == 0:
                    stream.flush()
                    os.fsync(stream.fileno())
                    raise CalibrationDatasetCrashInjectionV1(failpoint)
            stream.flush()
            os.fsync(stream.fileno())
        replace_with_retry(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)
    return round((time.perf_counter_ns() - started) / 1_000_000.0, 6)


def _logical_ledger_digest(entries) -> str:
    return canonical_digest({
        "source_schema": "m3m3-shadow-decision-ledger-entry/v1",
        "entries": [
            {"ledger_entry_id": entry.ledger_entry_id, "entry_hash": entry.entry_hash}
            for entry in entries
        ],
    })


def _all_outcomes(reader: OutcomeObservationReaderV1) -> tuple[OutcomeObservationV1, ...]:
    rows = reader._connection.execute(  # read-only boundary; store has no all() API in V1
        "SELECT * FROM outcome_observation_v1 ORDER BY sequence"
    ).fetchall()
    return tuple(reader._observation(row) for row in rows)


def _logical_outcome_digest(observations: Iterable[OutcomeObservationV1]) -> str:
    values = sorted(
        observations,
        key=lambda value: (
            value.ledger_entry_id, value.horizon_seconds, value.observation_id,
        ),
    )
    return canonical_digest({
        "source_schema": "m3m3-outcome-observation/v1",
        "observations": [
            {
                "outcome_observation_id": value.observation_id,
                "observation_hash": value.observation_hash,
            }
            for value in values
        ],
    })


def _schema_digest(connection: Any) -> str:
    rows = connection.execute(
        """SELECT type,name,tbl_name,sql FROM sqlite_master
           WHERE name NOT LIKE 'sqlite_%'
           ORDER BY type,name,tbl_name"""
    ).fetchall()
    return canonical_digest({
        "objects": [
            {"type": row[0], "name": row[1], "table": row[2], "sql": row[3]}
            for row in rows
        ],
    })


def _outcomes_at_or_before(
    reader: OutcomeObservationReaderV1, cutoff_sequence: int,
) -> tuple[OutcomeObservationV1, ...]:
    rows = reader._connection.execute(
        """SELECT * FROM outcome_observation_v1
           WHERE sequence<=? ORDER BY sequence""",
        (cutoff_sequence,),
    ).fetchall()
    return tuple(reader._observation(row) for row in rows)


def _validate_logical_sources(
    ledger_path: Path, outcome_path: Path, expected: Mapping[str, Any],
    *, allow_append_only_growth: bool = True,
) -> None:
    """Allow a new append-only tail while proving captured prefixes unchanged."""
    decision = expected["decision"]
    outcome = expected["outcome"]
    with ShadowDecisionLedgerReaderV1(ledger_path) as ledger_reader:
        ledger_reader._connection.execute("BEGIN")
        try:
            verification = ledger_reader.verify()
            if verification.status.value != "VALID":
                raise CalibrationDatasetContradictionV1(
                    CalibrationDatasetContradictionCodeV1.LEDGER_INVALID,
                    str(ledger_path),
                )
            cutoff = int(decision["cutoff_sequence"])
            rows = ledger_reader._connection.execute(
                """SELECT * FROM shadow_decision_ledger_v1
                   WHERE sequence<=? ORDER BY sequence""",
                (cutoff,),
            ).fetchall()
            entries = tuple(ledger_reader._entry(row) for row in rows)
            actual_head_hash = GENESIS_HASH_V1 if not rows else rows[-1]["entry_hash"]
            valid = (
                (
                    verification.head_sequence >= cutoff
                    if allow_append_only_growth
                    else verification.head_sequence == cutoff
                )
                and len(entries) == cutoff
                and actual_head_hash == decision["cutoff_head_hash"]
                and _logical_ledger_digest(entries) == decision["logical_digest"]
                and _schema_digest(ledger_reader._connection)
                == decision["schema_digest"]
            )
        finally:
            ledger_reader._connection.execute("ROLLBACK")
    if not valid:
        raise CalibrationDatasetContradictionV1(
            CalibrationDatasetContradictionCodeV1.SOURCE_CHANGED_DURING_BUILD,
            "decision-ledger-prefix",
        )
    with OutcomeObservationReaderV1(outcome_path) as outcome_reader:
        outcome_reader._connection.execute("BEGIN")
        try:
            cutoff = int(outcome["cutoff_sequence"])
            maximum = int(outcome_reader._connection.execute(
                "SELECT COALESCE(MAX(sequence),0) FROM outcome_observation_v1"
            ).fetchone()[0])
            rows = outcome_reader._connection.execute(
                """SELECT * FROM outcome_observation_v1
                   WHERE sequence<=? ORDER BY sequence""",
                (cutoff,),
            ).fetchall()
            observations = tuple(outcome_reader._observation(row) for row in rows)
            cutoff_hash = None if not rows else rows[-1]["observation_hash"]
            valid = (
                (maximum >= cutoff if allow_append_only_growth else maximum == cutoff)
                and len(rows) == cutoff
                and cutoff_hash == outcome["cutoff_observation_hash"]
                and _logical_outcome_digest(observations) == outcome["logical_digest"]
                and _schema_digest(outcome_reader._connection)
                == outcome["schema_digest"]
            )
        finally:
            outcome_reader._connection.execute("ROLLBACK")
    if not valid:
        raise CalibrationDatasetContradictionV1(
            CalibrationDatasetContradictionCodeV1.SOURCE_CHANGED_DURING_BUILD,
            "outcome-prefix",
        )


def _load_policy_metadata(path: Path) -> dict[str, Any]:
    value = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(value.get("policy_versions"), dict) or not isinstance(
        value.get("policy_digests"), dict
    ):
        raise ValueError("frozen decision policy metadata is incomplete")
    return value


def _logical_policy_metadata_digest(value: Mapping[str, Any]) -> str:
    versions = value["policy_versions"]
    digests = value["policy_digests"]
    return canonical_digest({
        "policy_versions": {
            name: versions.get(name)
            for name in ("materialization", "fusion", "decision", "risk")
        },
        "policy_digests": {
            name: digests.get(name) for name in ("fusion", "decision", "risk")
        },
    })


def _selected_entry(entry, policy: CalibrationDatasetBuildPolicyV1) -> bool:
    content = entry.content
    if policy.chain_scopes and content.chain not in policy.chain_scopes:
        return False
    if policy.network_scopes and content.network not in policy.network_scopes:
        return False
    if (
        policy.minimum_coverage_ratio is not None
        and content.coverage_ratio < policy.minimum_coverage_ratio
    ):
        return False
    return True


def build_calibration_dataset_v1(
    config: CalibrationDatasetBuildConfigV1, *, allow_test_root: bool = False,
    max_rows: int | None = None, _failpoint: str | None = None,
) -> dict[str, Any]:
    if EXECUTION_ENABLED or not SHADOW_ONLY:
        raise RuntimeError("calibration dataset builder requires shadow-only execution-disabled mode")
    if max_rows is not None and (type(max_rows) is not int or max_rows < 1):
        raise ValueError("max_rows must be positive")
    root = validate_calibration_dataset_root_v1(
        config.output_root, allow_test_root=allow_test_root,
    )
    paths = CalibrationDatasetPathsV1.from_root(root)
    ledger_path, policy_path, outcome_path = _resolve_sources(config)
    build_policy_digest = config.policy.policy_digest
    source_raw_before = {
        "ledger": file_fingerprint(ledger_path)["sha256"],
        "policy_metadata": _file_sha256(policy_path),
        "outcome": file_fingerprint(outcome_path)["sha256"],
    }
    frozen_policy_metadata = _load_policy_metadata(policy_path)
    policy_metadata_digest = _logical_policy_metadata_digest(frozen_policy_metadata)
    with ShadowDecisionLedgerReaderV1(ledger_path) as ledger_reader, \
            OutcomeObservationReaderV1(outcome_path) as outcome_reader:
        ledger_reader._connection.execute("BEGIN")
        outcome_reader._connection.execute("BEGIN")
        verification = ledger_reader.verify()
        if verification.status.value != "VALID":
            _raise = CalibrationDatasetContradictionV1(
                CalibrationDatasetContradictionCodeV1.LEDGER_INVALID, str(ledger_path),
            )
            raise _raise
        ledger_entries = ledger_reader.entries()
        outcome_tip = outcome_reader._connection.execute(
            """SELECT sequence,observation_hash FROM outcome_observation_v1
               ORDER BY sequence DESC LIMIT 1"""
        ).fetchone()
        outcome_cutoff = 0 if outcome_tip is None else int(outcome_tip[0])
        outcome_cutoff_hash = None if outcome_tip is None else outcome_tip[1]
        all_outcomes = _outcomes_at_or_before(outcome_reader, outcome_cutoff)
        if any(outcome.source_priority == WATCH_TARGET_SOURCES_V1 for outcome in all_outcomes):
            raise ValueError("fixture watch outcomes are excluded from calibration builds")
        ledger_digest = _logical_ledger_digest(ledger_entries)
        outcome_digest = _logical_outcome_digest(all_outcomes)
        source_snapshot = {
            "schema_version": "m3m3-calibration-logical-source-snapshot/v1",
            "decision": {
                "cutoff_sequence": verification.head_sequence,
                "cutoff_entry_id": (
                    None if not ledger_entries else ledger_entries[-1].ledger_entry_id
                ),
                "cutoff_head_hash": verification.head_entry_hash,
                "logical_digest": ledger_digest,
                "schema_digest": _schema_digest(ledger_reader._connection),
            },
            "outcome": {
                "cutoff_sequence": outcome_cutoff,
                "cutoff_observation_hash": outcome_cutoff_hash,
                "logical_digest": outcome_digest,
                "schema_digest": _schema_digest(outcome_reader._connection),
            },
            "policy": {
                "logical_digest": policy_metadata_digest,
                "file_sha256": source_raw_before["policy_metadata"],
            },
        }
        source_snapshot["logical_source_snapshot_digest"] = canonical_digest(
            source_snapshot
        )
        build_id = canonical_digest({
            "row_schema_version": CALIBRATION_DATASET_ROW_SCHEMA_V1,
            "build_policy_digest": build_policy_digest,
            "ledger_source_digest": ledger_digest,
            "policy_metadata_digest": policy_metadata_digest,
            "outcome_source_digest": outcome_digest,
        })
        root.mkdir(parents=True, exist_ok=True)
        by_entry = {entry.ledger_entry_id: entry for entry in ledger_entries}
        grouped: defaultdict[tuple[str, int], list[OutcomeObservationV1]] = defaultdict(list)
        for outcome in all_outcomes:
            if outcome.horizon_seconds in config.policy.included_horizons:
                grouped[(outcome.ledger_entry_id, outcome.horizon_seconds)].append(outcome)
        selected: list[tuple[Any, OutcomeObservationV1]] = []
        for key in sorted(grouped):
            entry = by_entry.get(key[0])
            if entry is None:
                raise CalibrationDatasetContradictionV1(
                    CalibrationDatasetContradictionCodeV1.JOIN_IDENTITY_MISMATCH,
                    f"orphan-outcome:{key[0]}:{key[1]}",
                )
            outcome = resolve_non_superseded_outcome_v1(grouped[key])
            validate_decision_outcome_join_v1(entry, outcome)
            if not _selected_entry(entry, config.policy):
                continue
            if outcome.status.value not in config.policy.accepted_outcome_statuses:
                continue
            if (
                outcome.status.value == "MISSING_INPUT"
                and not config.policy.include_missing_outcomes
            ):
                continue
            selected.append((entry, outcome))
        selected.sort(key=lambda pair: (
            pair[0].content.evaluated_at_utc, pair[0].content.chain,
            pair[0].content.network, pair[0].content.token_address,
            pair[0].ledger_entry_id, pair[1].horizon_seconds,
        ))
        with CalibrationDatasetStoreV1(
            paths.sqlite, build_id=build_id, policy=config.policy,
            ledger_source_digest=ledger_digest,
            policy_metadata_digest=policy_metadata_digest,
            outcome_source_digest=outcome_digest,
        ) as store:
            inserted = 0
            processed = 0
            for entry, outcome in selected:
                if max_rows is not None and processed >= max_rows:
                    break
                if _failpoint == "BEFORE_ROW_BUILD" and processed == 0:
                    raise CalibrationDatasetCrashInjectionV1(_failpoint)
                if _failpoint == "AFTER_JOIN" and processed == 0:
                    raise CalibrationDatasetCrashInjectionV1(_failpoint)
                row = build_calibration_dataset_row_v1(
                    entry, outcome, build_policy=config.policy,
                    frozen_policy_metadata=frozen_policy_metadata,
                )
                existed = store.get(row.dataset_row_id) is not None
                store.append(row)
                inserted += 0 if existed else 1
                processed += 1
                if _failpoint == "AFTER_ROW_INSERT" and processed == 1:
                    raise CalibrationDatasetCrashInjectionV1(_failpoint)
            complete = processed == len(selected)
            if not complete:
                return {
                    "status": "PARTIAL", "build_id": build_id,
                    "selected_rows": len(selected), "processed_rows": processed,
                    "inserted_rows": inserted, "stored_rows": store.row_count,
                    "dataset_digest": store.dataset_digest,
                    "execution_enabled": False, "shadow_only": True,
                }
            rows = store.rows()
            audit_started = time.perf_counter_ns()
            audit = audit_calibration_dataset_v1(
                rows, ledger_entries=ledger_entries, build_policy=config.policy,
                ledger_verification_status=verification.status.value,
            )
            audit_ms = round((time.perf_counter_ns() - audit_started) / 1_000_000.0, 6)
            audit["audit_ms"] = audit_ms
            if audit["status"] != "VALID":
                raise ValueError("calibration dataset leakage audit failed")
            quality = calibration_dataset_quality_report_v1(rows)
            export_ms = _export_jsonl(
                paths.jsonl, rows,
                failpoint="DURING_EXPORT" if _failpoint == "DURING_EXPORT" else None,
            )
            counts_by_horizon = Counter(str(row.horizon_seconds) for row in rows)
            counts_by_decision = Counter(row.analytical_decision for row in rows)
            counts_by_risk = Counter(row.risk_decision for row in rows)
            counts_by_status = Counter(row.outcome_status for row in rows)
            manifest = {
                "schema_version": CALIBRATION_DATASET_MANIFEST_SCHEMA_V1,
                "build_id": build_id,
                "created_at_utc": config.created_at_utc,
                "git_head": config.code_head,
                "dataset_schema_version": CALIBRATION_DATASET_ROW_SCHEMA_V1,
                "build_policy": config.policy.to_dict(),
                "build_policy_digest": config.policy.policy_digest,
                "sources": {
                    "decision_ledger": {
                        "path": str(ledger_path), "digest": ledger_digest,
                        "file_sha256": source_raw_before["ledger"],
                    },
                    "frozen_policy_metadata": {
                        "path": str(policy_path),
                        "digest": policy_metadata_digest,
                        "file_sha256": source_raw_before["policy_metadata"],
                    },
                    "outcome_store": {
                        "path": str(outcome_path), "digest": outcome_digest,
                        "file_sha256": source_raw_before["outcome"],
                    },
                },
                "logical_source_snapshot": source_snapshot,
                "allow_source_growth": config.allow_source_growth,
                "row_count": len(rows),
                "counts_by_horizon": dict(sorted(
                    counts_by_horizon.items(), key=lambda item: int(item[0])
                )),
                "counts_by_decision": dict(sorted(counts_by_decision.items())),
                "counts_by_risk_decision": dict(sorted(counts_by_risk.items())),
                "counts_by_outcome_status": dict(sorted(counts_by_status.items())),
                "temporal_range": quality["temporal_range"],
                "dataset_digest": store.dataset_digest,
                "execution_enabled": False,
                "shadow_only": True,
            }
            if _failpoint == "BEFORE_MANIFEST_UPDATE":
                raise CalibrationDatasetCrashInjectionV1(_failpoint)
            _atomic_json(paths.quality_report, quality)
            _atomic_json(paths.audit_report, audit)
            _atomic_json(paths.manifest, manifest)
            source_raw_after = {
                "ledger": file_fingerprint(ledger_path)["sha256"],
                "policy_metadata": _file_sha256(policy_path),
                "outcome": file_fingerprint(outcome_path)["sha256"],
            }
            if config.policy.policy_digest != build_policy_digest:
                raise CalibrationDatasetContradictionV1(
                    CalibrationDatasetContradictionCodeV1.SOURCE_CHANGED_DURING_BUILD,
                    "dataset-build-policy",
                )
            if source_raw_after["policy_metadata"] != source_raw_before[
                "policy_metadata"
            ]:
                raise CalibrationDatasetContradictionV1(
                    CalibrationDatasetContradictionCodeV1.SOURCE_CHANGED_DURING_BUILD,
                    "policy-metadata",
                )
            if config.allow_source_growth:
                _validate_logical_sources(
                    ledger_path, outcome_path, source_snapshot,
                )
            else:
                _validate_logical_sources(
                    ledger_path, outcome_path, source_snapshot,
                    allow_append_only_growth=False,
                )
                if source_raw_after != source_raw_before:
                    raise CalibrationDatasetContradictionV1(
                        CalibrationDatasetContradictionCodeV1.SOURCE_CHANGED_DURING_BUILD,
                        build_id,
                    )
            return {
                "status": "COMPLETE", "build_id": build_id,
                "selected_rows": len(selected), "processed_rows": processed,
                "inserted_rows": inserted, "stored_rows": store.row_count,
                "dataset_digest": store.dataset_digest,
                "audit_status": audit["status"], "audit_ms": audit_ms,
                "export_ms": export_ms, "execution_enabled": False,
                "shadow_only": True,
                "logical_source_snapshot": source_snapshot,
            }


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="calibration-dataset-builder")
    parser.add_argument("--decision-root", type=Path, required=True)
    parser.add_argument("--outcome-root", type=Path, required=True)
    parser.add_argument("--output-root", type=Path, required=True)
    parser.add_argument("--code-head", required=True)
    parser.add_argument("--created-at-utc", default=None)
    parser.add_argument(
        "--horizon", type=int, action="append", dest="horizons",
        help="Included horizon; repeat as needed (defaults to V1 horizons).",
    )
    parser.add_argument("--chain", action="append", dest="chains")
    parser.add_argument("--network", action="append", dest="networks")
    parser.add_argument("--minimum-coverage", type=float, default=None)
    parser.add_argument("--exclude-missing-outcomes", action="store_true")
    parser.add_argument("--allow-source-growth", action="store_true")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    defaults = CalibrationDatasetBuildPolicyV1()
    policy = CalibrationDatasetBuildPolicyV1(
        included_horizons=(
            defaults.included_horizons
            if args.horizons is None else tuple(sorted(set(args.horizons)))
        ),
        accepted_outcome_statuses=defaults.accepted_outcome_statuses,
        chain_scopes=() if args.chains is None else tuple(args.chains),
        network_scopes=() if args.networks is None else tuple(args.networks),
        minimum_coverage_ratio=args.minimum_coverage,
        include_missing_outcomes=not args.exclude_missing_outcomes,
    )
    config = CalibrationDatasetBuildConfigV1(
        args.decision_root, args.outcome_root, args.output_root,
        args.code_head, args.created_at_utc or _utc_now(), policy,
        allow_source_growth=args.allow_source_growth,
    )
    result = build_calibration_dataset_v1(config)
    print(json.dumps(result, sort_keys=True, indent=2, allow_nan=False))
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())


__all__ = [
    "CALIBRATION_DATASET_MANIFEST_SCHEMA_V1", "CalibrationDatasetBuildConfigV1",
    "CalibrationDatasetCrashInjectionV1", "CalibrationDatasetPathsV1",
    "build_calibration_dataset_v1", "main", "validate_calibration_dataset_root_v1",
]
