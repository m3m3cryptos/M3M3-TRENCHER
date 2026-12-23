"""Bounded, offline and shadow-only V6.8.2 outcome observer."""
from __future__ import annotations

import argparse
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import time
from typing import Any, Callable
from uuid import uuid4

from m3m3.decision.outcome_observation_contract_v1 import (
    OUTCOME_OBSERVATION_SCHEMA_V1,
    OutcomeObservationPolicyV1,
    OutcomeObservationStatusV1,
)
from m3m3.decision.outcome_observation_v1 import (
    FusedMarketEvidenceReaderV1,
    MissingMarketEvidenceReaderV1,
    observe_decision_outcome_v1,
)
from m3m3.decision.signal_contract_v1 import canonical_utc, parse_utc
from m3m3.storage.outcome_observation_v1 import OutcomeObservationStoreV1
from m3m3.storage.shadow_decision_ledger_v1 import ShadowDecisionLedgerReaderV1
from m3m3.runtime.supervisor import RuntimeLock
from m3m3.core.atomic_replace_v1 import replace_with_retry


EXECUTION_ENABLED = False
SHADOW_ONLY = True
OUTCOME_RUNTIME_SCHEMA_V1 = "m3m3-shadow-outcome-observer/v1"


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace(
        "+00:00", "Z"
    )


def _datetime_utc(value: datetime) -> str:
    return value.isoformat(timespec="microseconds").replace("+00:00", "Z")


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[3]


def _within(path: Path, parent: Path) -> bool:
    try:
        path.relative_to(parent)
        return True
    except ValueError:
        return False


def validate_outcome_root_v1(
    path: str | Path, *, allow_test_root: bool = False,
) -> Path:
    root = Path(path).resolve()
    if allow_test_root:
        if root == Path(root.anchor):
            raise ValueError("test outcome root cannot be a filesystem root")
        return root
    allowed = (
        _repo_root() / "data" / "shadow" / "outcome_observation" / "v6_8_2"
    ).resolve()
    if root == allowed or not _within(root, allowed):
        raise ValueError("outcome root requires a v6_8_2 run-id subdirectory")
    if root.exists() and not root.is_dir():
        raise ValueError("outcome root must be a directory")
    return root


@dataclass(frozen=True)
class ShadowOutcomeObserverPathsV1:
    root: Path
    state_db: Path
    lock: Path
    start_metadata: Path
    pid_metadata: Path
    telemetry_jsonl: Path
    final_report: Path

    @classmethod
    def from_root(cls, root: Path) -> "ShadowOutcomeObserverPathsV1":
        return cls(
            root, root / "state" / "outcomes.sqlite3",
            root / "process" / "observer.lock",
            root / "process" / "start.json", root / "process" / "pid.json",
            root / "telemetry" / "snapshots.jsonl",
            root / "reports" / "final-report.json",
        )


@dataclass(frozen=True)
class ShadowOutcomeObserverConfigV1:
    ledger_db: Path
    fused_db: Path | None
    evaluation_boundary_utc: str
    policy: OutcomeObservationPolicyV1 = field(
        default_factory=OutcomeObservationPolicyV1
    )
    max_observations_per_cycle: int = 100

    def __post_init__(self) -> None:
        object.__setattr__(self, "ledger_db", Path(self.ledger_db).resolve())
        if self.fused_db is not None:
            object.__setattr__(self, "fused_db", Path(self.fused_db).resolve())
        object.__setattr__(self, "evaluation_boundary_utc", canonical_utc(
            self.evaluation_boundary_utc
        ))
        if type(self.max_observations_per_cycle) is not int \
                or self.max_observations_per_cycle < 1:
            raise ValueError("max observations per cycle must be positive")
        if not isinstance(self.policy, OutcomeObservationPolicyV1):
            raise ValueError("validated outcome policy required")


class ShadowOutcomeObserverV1:
    """Materializes descriptive outcomes without altering source or ledger DBs."""

    def __init__(
        self, *, root: str | Path, config: ShadowOutcomeObserverConfigV1,
        allow_test_root: bool = False,
        clock: Callable[[], str] = _utc_now,
    ):
        self.root = validate_outcome_root_v1(root, allow_test_root=allow_test_root)
        self.paths = ShadowOutcomeObserverPathsV1.from_root(self.root)
        self.config = config
        self.clock = clock
        self.run_id = self.root.name
        self.started_at_utc: str | None = None
        self._closed = False
        self._lock = RuntimeLock(self.paths.lock)
        self._ledger: ShadowDecisionLedgerReaderV1 | None = None
        self._evidence: FusedMarketEvidenceReaderV1 | MissingMarketEvidenceReaderV1 | None = None
        self._store: OutcomeObservationStoreV1 | None = None

    def __enter__(self) -> "ShadowOutcomeObserverV1":
        self.start()
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close(clean_shutdown=exc_type is None)

    @property
    def store(self) -> OutcomeObservationStoreV1:
        if self._store is None:
            raise RuntimeError("outcome observer is not started")
        return self._store

    @property
    def ledger(self) -> ShadowDecisionLedgerReaderV1:
        if self._ledger is None:
            raise RuntimeError("outcome observer is not started")
        return self._ledger

    @property
    def evidence(self):
        if self._evidence is None:
            raise RuntimeError("outcome observer is not started")
        return self._evidence

    def _write_json(self, path: Path, value: dict[str, Any]) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = path.with_name(f".{path.name}.{os.getpid()}.{uuid4().hex}.tmp")
        try:
            temporary.write_text(
                json.dumps(value, sort_keys=True, indent=2, allow_nan=False) + "\n",
                encoding="utf-8",
            )
            replace_with_retry(temporary, path)
        finally:
            temporary.unlink(missing_ok=True)

    def start(self) -> None:
        if self._store is not None:
            return
        if EXECUTION_ENABLED or not SHADOW_ONLY:
            raise RuntimeError("outcome observer requires shadow-only execution-disabled mode")
        if not self.config.ledger_db.is_file():
            raise ValueError("immutable decision ledger DB is missing")
        if self.config.fused_db is not None and not self.config.fused_db.is_file():
            raise ValueError("fused evidence DB is missing")
        self._lock.acquire()
        try:
            self.root.mkdir(parents=True, exist_ok=True)
            self._ledger = ShadowDecisionLedgerReaderV1(self.config.ledger_db)
            verification = self._ledger.verify()
            if verification.status.value != "VALID":
                raise ValueError("immutable decision ledger verification failed")
            self._evidence = (
                MissingMarketEvidenceReaderV1()
                if self.config.fused_db is None
                else FusedMarketEvidenceReaderV1(self.config.fused_db)
            )
            self._store = OutcomeObservationStoreV1(self.paths.state_db)
            self.started_at_utc = self.clock()
            metadata = {
                "schema_version": OUTCOME_RUNTIME_SCHEMA_V1,
                "run_id": self.run_id,
                "pid": os.getpid(),
                "started_at_utc": self.started_at_utc,
                "evaluation_boundary_utc": self.config.evaluation_boundary_utc,
                "ledger_db": str(self.config.ledger_db),
                "fused_db": None if self.config.fused_db is None else str(self.config.fused_db),
                "policy_version": self.config.policy.policy_version,
                "policy_digest": self.config.policy.policy_digest,
                "horizons_seconds": list(self.config.policy.horizons_seconds),
                "source_priority": list(self.config.policy.source_priority),
                "shadow_only": True,
                "execution_enabled": False,
            }
            self._write_json(self.paths.start_metadata, metadata)
            self._write_json(self.paths.pid_metadata, {
                "schema_version": OUTCOME_RUNTIME_SCHEMA_V1,
                "run_id": self.run_id, "pid": os.getpid(),
                "started_at_utc": self.started_at_utc,
            })
        except BaseException:
            self._close_resources()
            self._lock.release()
            raise

    def seed(self, *, now_utc: str | None = None) -> int:
        now = canonical_utc(now_utc or self.config.evaluation_boundary_utc)
        created_before = len(self.store.tasks())
        for entry in self.ledger.entries():
            for horizon in self.config.policy.horizons_seconds:
                target = _datetime_utc(
                    parse_utc(entry.content.evaluated_at_utc)
                    + timedelta(seconds=horizon)
                )
                self.store.schedule(
                    ledger_entry_id=entry.ledger_entry_id,
                    evaluation_id=entry.content.evaluation_id,
                    chain=entry.content.chain, network=entry.content.network,
                    token_address=entry.content.token_address,
                    horizon_seconds=horizon, target_at_utc=target,
                    policy=self.config.policy, now_utc=now,
                )
        return len(self.store.tasks()) - created_before

    def cycle(
        self, *, boundary_utc: str | None = None,
        _failpoint: str | None = None,
    ) -> dict[str, Any]:
        boundary = canonical_utc(boundary_utc or self.config.evaluation_boundary_utc)
        cycle = self.store.next_cycle()
        self.seed(now_utc=boundary)
        self.store.advance_horizons(boundary_utc=boundary)
        processed = 0
        for task in self.store.ready_tasks(limit=self.config.max_observations_per_cycle):
            entry = self.ledger.get_by_entry_id(task.ledger_entry_id)
            if entry is None:
                self.store.fail_task(
                    task.task_id, code="LEDGER_ENTRY_MISSING", now_utc=boundary,
                )
                continue
            self.store.start_attempt(task.task_id, now_utc=boundary)
            previous = self.store.latest_for_task(task.task_id)
            observation = observe_decision_outcome_v1(
                entry, horizon_seconds=task.horizon_seconds,
                evidence=self.evidence, evaluation_boundary_utc=boundary,
                recorded_at_utc=boundary, policy=self.config.policy,
                supersedes_observation_id=(
                    previous.observation_id if previous is not None else None
                ),
                _failpoint=(
                    _failpoint if _failpoint in {
                        "BEFORE_EVIDENCE_SELECTION",
                        "AFTER_REFERENCE_SELECTION",
                        "AFTER_TARGET_SELECTION_AND_DERIVATION",
                    } else None
                ),
            )
            self.store.record(
                task.task_id, observation,
                _failpoint=(
                    _failpoint if _failpoint in {
                        "AFTER_OUTCOME_APPEND", "BEFORE_SCHEDULER_STATE_COMMIT",
                    } else None
                ),
            )
            processed += 1
            _failpoint = None
        payload = self._telemetry(cycle=cycle, boundary_utc=boundary, processed=processed)
        self.store.append_telemetry(
            cycle=cycle, recorded_at_utc=boundary, payload=payload,
        )
        self.paths.telemetry_jsonl.parent.mkdir(parents=True, exist_ok=True)
        with self.paths.telemetry_jsonl.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(payload, sort_keys=True, allow_nan=False) + "\n")
        return payload

    def _telemetry(
        self, *, cycle: int, boundary_utc: str, processed: int,
    ) -> dict[str, Any]:
        stats = self.store.stats()
        observations = [
            item for task in self.store.tasks()
            if (item := self.store.latest_for_task(task.task_id)) is not None
        ]
        delays = [
            max(0.0, (
                parse_utc(item.recorded_at_utc) - parse_utc(item.target_at_utc)
            ).total_seconds())
            for item in observations
            if item.status in {
                OutcomeObservationStatusV1.COMPLETE,
                OutcomeObservationStatusV1.PARTIAL,
            }
        ]
        source_counts: dict[str, int] = {}
        for item in observations:
            source = "MISSING_INPUT" if item.reference is None else item.reference.source_name
            source_counts[source] = source_counts.get(source, 0) + 1
        delays.sort()
        return {
            "schema_version": OUTCOME_RUNTIME_SCHEMA_V1,
            "run_id": self.run_id, "cycle": cycle,
            "recorded_at_utc": boundary_utc,
            "processed_this_cycle": processed,
            **stats,
            "counts_by_source": dict(sorted(source_counts.items())),
            "observable_delay_seconds": {
                "count": len(delays),
                "average": 0.0 if not delays else sum(delays) / len(delays),
                "max": 0.0 if not delays else max(delays),
            },
            "shadow_only": True,
            "execution_enabled": False,
        }

    def run(
        self, *, duration_seconds: float | None = None,
        max_cycles: int | None = None, cycle_interval_seconds: float = 0.0,
        sleep: Callable[[float], None] = time.sleep,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> dict[str, Any]:
        if (duration_seconds is None) == (max_cycles is None):
            raise ValueError("exactly one bounded stop condition is required")
        if duration_seconds is not None and duration_seconds <= 0:
            raise ValueError("duration must be positive")
        if max_cycles is not None and max_cycles < 1:
            raise ValueError("max cycles must be positive")
        if cycle_interval_seconds < 0:
            raise ValueError("cycle interval cannot be negative")
        started = monotonic()
        cycles = 0
        while True:
            if max_cycles is not None and cycles >= max_cycles:
                break
            if duration_seconds is not None and monotonic() - started >= duration_seconds:
                break
            self.cycle()
            cycles += 1
            if cycle_interval_seconds:
                remaining = (
                    cycle_interval_seconds if duration_seconds is None else min(
                        cycle_interval_seconds,
                        max(0.0, duration_seconds - (monotonic() - started)),
                    )
                )
                if remaining:
                    sleep(remaining)
        return self.final_report(clean_shutdown=True)

    def final_report(self, *, clean_shutdown: bool) -> dict[str, Any]:
        report = {
            "schema_version": OUTCOME_RUNTIME_SCHEMA_V1,
            "outcome_schema_version": OUTCOME_OBSERVATION_SCHEMA_V1,
            "run_id": self.run_id,
            "started_at_utc": self.started_at_utc,
            "finished_at_utc": self.clock(),
            "evaluation_boundary_utc": self.config.evaluation_boundary_utc,
            "policy_version": self.config.policy.policy_version,
            "policy_digest": self.config.policy.policy_digest,
            "source_priority": list(self.config.policy.source_priority),
            "stats": self.store.stats(),
            "ledger_entries": self.ledger.entries_total,
            "clean_shutdown": bool(clean_shutdown),
            "shadow_only": True,
            "execution_enabled": False,
            "decision_feedback_writes": 0,
        }
        self._write_json(self.paths.final_report, report)
        return report

    def _close_resources(self) -> None:
        for resource_name in ("_store", "_evidence", "_ledger"):
            resource = getattr(self, resource_name)
            if resource is not None:
                resource.close()
                setattr(self, resource_name, None)

    def close(self, *, clean_shutdown: bool = True) -> None:
        if self._closed:
            return
        if self._store is not None:
            self.final_report(clean_shutdown=clean_shutdown)
        self._close_resources()
        self._lock.release()
        self._closed = True


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="shadow-outcome-observer")
    parser.add_argument("--shadow", action="store_true", required=True)
    parser.add_argument("--execution-disabled", action="store_true", required=True)
    parser.add_argument("--outcome-root", type=Path, required=True)
    parser.add_argument("--ledger-db", type=Path, required=True)
    parser.add_argument("--fused-snapshots-db", type=Path)
    parser.add_argument("--evaluation-boundary", required=True)
    bounds = parser.add_mutually_exclusive_group(required=True)
    bounds.add_argument("--duration", type=float)
    bounds.add_argument("--max-cycles", type=int)
    parser.add_argument("--cycle-interval", type=float, default=0.0)
    parser.add_argument("--max-observations-per-cycle", type=int, default=100)
    return parser


def main(argv: list[str] | None = None) -> int:
    arguments = _build_parser().parse_args(argv)
    if not arguments.shadow or not arguments.execution_disabled:
        raise ValueError("CLI requires --shadow --execution-disabled")
    config = ShadowOutcomeObserverConfigV1(
        arguments.ledger_db, arguments.fused_snapshots_db,
        arguments.evaluation_boundary,
        max_observations_per_cycle=arguments.max_observations_per_cycle,
    )
    with ShadowOutcomeObserverV1(root=arguments.outcome_root, config=config) as observer:
        observer.run(
            duration_seconds=arguments.duration, max_cycles=arguments.max_cycles,
            cycle_interval_seconds=arguments.cycle_interval,
        )
    return 0


__all__ = [
    "EXECUTION_ENABLED", "OUTCOME_RUNTIME_SCHEMA_V1", "SHADOW_ONLY",
    "ShadowOutcomeObserverConfigV1", "ShadowOutcomeObserverPathsV1",
    "ShadowOutcomeObserverV1", "validate_outcome_root_v1",
]


if __name__ == "__main__":
    raise SystemExit(main())
