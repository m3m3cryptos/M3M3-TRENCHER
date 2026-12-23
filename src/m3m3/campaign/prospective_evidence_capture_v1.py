"""Bounded, durable and shadow-only V6.8.3a prospective evidence capture."""
from __future__ import annotations

import argparse
from collections import Counter, deque
from contextlib import closing as close_resource, contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import sqlite3
import time
from typing import Any, Callable, Mapping
from uuid import uuid4

from m3m3.campaign.calibration_dataset_builder_v1 import (
    CalibrationDatasetBuildConfigV1,
    build_calibration_dataset_v1,
)
from m3m3.campaign.prospective_capture_summary_v1 import ProspectiveCaptureSummaryV1
from m3m3.decision.calibration_dataset_contract_v1 import (
    CalibrationDatasetBuildPolicyV1,
)
from m3m3.decision.outcome_observation_contract_v1 import (
    OutcomeObservationPolicyV1,
    OutcomeObservationStatusV1,
    OutcomeReplayStatusV1,
    WATCH_TARGET_SOURCES_V1,
)
from m3m3.decision.outcome_observation_v1 import (
    FusedMarketEvidenceReaderV1,
    observe_decision_outcome_v1,
    replay_decision_outcome_v1,
    select_target_evidence_v1,
)
from m3m3.decision.prospective_evidence_contract_v1 import (
    CalibrationReadinessPolicyV1,
    ProspectiveCapturePolicyV1,
    ProspectiveCaptureStateV1,
    ProspectiveCaptureWarningCodeV1,
    prospective_capture_task_id_v1,
)
from m3m3.decision.shadow_decision_ledger_contract_v1 import ShadowDecisionLedgerEntryV1
from m3m3.decision.signal_contract_v1 import canonical_utc, parse_utc
from m3m3.runtime.supervisor import RuntimeLock
from m3m3.storage.sqlite_file_evidence import file_fingerprint
from m3m3.storage.admitted_watch_price_v1 import AdmittedWatchPriceReaderV1
from m3m3.storage.outcome_observation_v1 import (
    OutcomeObservationCrashInjectionV1,
    OutcomeObservationStoreV1,
)
from m3m3.storage.prospective_evidence_v1 import (
    ProspectiveCaptureCrashInjectionV1,
    ProspectiveCaptureStateStoreV1,
    ProspectiveCaptureTaskV1,
)
from m3m3.storage.shadow_decision_ledger_v1 import ShadowDecisionLedgerReaderV1
from m3m3.core.atomic_replace_v1 import replace_with_retry


EXECUTION_ENABLED = False
SHADOW_ONLY = True
PROSPECTIVE_CAPTURE_RUNTIME_SCHEMA_V1 = "m3m3-prospective-evidence-capture/v1"
DATA_SUFFICIENCY_REPORT_SCHEMA_V1 = "m3m3-prospective-data-sufficiency/v1"


class _CaptureCycleYield(Exception):
    """A drain budget ended between durable operations."""


@dataclass
class _CaptureCycleWork:
    boundary: str
    discovery: deque[ShadowDecisionLedgerEntryV1] | None = None
    ready: deque[ProspectiveCaptureTaskV1] | None = None
    decisions_discovered: int = 0
    horizons_scheduled: int = 0
    scheduler_pending_when_discovery_blocked: int | None = None
    state_changes: int = 0
    late_outcomes_requeued: int = 0
    attempts: int = 0
    outcomes_recorded: int = 0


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


def validate_prospective_capture_root_v1(
    path: str | Path, *, allow_test_root: bool = False,
) -> Path:
    root = Path(path).resolve()
    if allow_test_root:
        if root == Path(root.anchor):
            raise ValueError("test prospective capture root cannot be a filesystem root")
        return root
    allowed = (
        _repo_root() / "data" / "shadow" / "prospective_evidence" / "v6_8_3a"
    ).resolve()
    if root.parent != allowed or not _within(root, allowed):
        raise ValueError("prospective capture root requires a v6_8_3a run-id subdirectory")
    if root.exists() and not root.is_dir():
        raise ValueError("prospective capture root must be a directory")
    return root


def _sqlite_fingerprint(path: Path) -> dict[str, Any]:
    """Fingerprint the durable database plus its WAL, never mutable SHM locks."""
    wal = path.with_name(path.name + "-wal")
    database = file_fingerprint(path)
    try:
        wal_fingerprint = file_fingerprint(wal) if wal.is_file() else None
    except FileNotFoundError:
        # The last writer can checkpoint and remove the WAL between the two reads.
        wal_fingerprint = None
    return {"database": database, "wal": wal_fingerprint}


def _atomic_json(path: Path, value: Mapping[str, Any]) -> None:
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


@dataclass(frozen=True)
class ProspectiveCapturePathsV1:
    root: Path
    capture_state_db: Path
    outcome_root: Path
    outcome_db: Path
    calibration_root: Path
    telemetry_jsonl: Path
    warnings_jsonl: Path
    sufficiency_report: Path
    final_report: Path
    start_metadata: Path
    pid_metadata: Path
    writer_lock: Path
    latest_dataset_reference: Path

    @classmethod
    def from_root(cls, root: Path) -> "ProspectiveCapturePathsV1":
        outcome_root = root / "outcomes"
        return cls(
            root, root / "capture-state.sqlite3", outcome_root,
            outcome_root / "state" / "outcomes.sqlite3",
            root / "calibration-datasets",
            root / "telemetry" / "snapshots.jsonl",
            root / "warnings" / "warnings.jsonl",
            root / "reports" / "data-sufficiency-report.json",
            root / "reports" / "final-report.json",
            root / "process" / "start.json", root / "process" / "pid.json",
            root / "process" / "capture.lock",
            root / "calibration-datasets" / "latest.json",
        )


@dataclass(frozen=True)
class ProspectiveCaptureConfigV1:
    decision_root: Path
    fused_db: Path
    code_head: str
    capture_policy: ProspectiveCapturePolicyV1 = field(
        default_factory=ProspectiveCapturePolicyV1
    )
    readiness_policy: CalibrationReadinessPolicyV1 = field(
        default_factory=CalibrationReadinessPolicyV1
    )
    require_source_immutability: bool = True
    # None rebuilds the dataset whenever outcomes changed. A positive interval
    # rebuilds at most once per interval (a forced build, e.g. at close, always
    # runs). Every build is a full copy, so per-cycle rebuilds grow disk use
    # quadratically over a long campaign.
    dataset_build_interval_seconds: float | None = None
    # Campaigns turn builds off: readiness reassessment v2 builds its own
    # dataset at review time, and a full copy per build grows with the run.
    dataset_builds_enabled: bool = True
    watch_price_db: Path | None = None
    strict_evidence: bool = False

    def __post_init__(self) -> None:
        object.__setattr__(self, "decision_root", Path(self.decision_root).resolve())
        object.__setattr__(self, "fused_db", Path(self.fused_db).resolve())
        if self.watch_price_db is not None:
            object.__setattr__(self, "watch_price_db", Path(self.watch_price_db).resolve())
            if self.dataset_builds_enabled:
                raise ValueError("fixture watch evidence is excluded from calibration builds")
        if not isinstance(self.code_head, str) or len(self.code_head) != 40 or any(
            character not in "0123456789abcdef" for character in self.code_head
        ):
            raise ValueError("code_head must be a lowercase Git SHA-1")
        if not isinstance(self.capture_policy, ProspectiveCapturePolicyV1):
            raise ValueError("validated prospective capture policy required")
        if not isinstance(self.readiness_policy, CalibrationReadinessPolicyV1):
            raise ValueError("validated calibration readiness policy required")
        if type(self.require_source_immutability) is not bool:
            raise ValueError("require_source_immutability must be boolean")
        if type(self.dataset_builds_enabled) is not bool:
            raise ValueError("dataset_builds_enabled must be boolean")
        if type(self.strict_evidence) is not bool:
            raise ValueError("strict_evidence must be boolean")
        interval = self.dataset_build_interval_seconds
        if interval is not None and (
            isinstance(interval, bool) or not isinstance(interval, (int, float))
            or not interval > 0
        ):
            raise ValueError("dataset_build_interval_seconds must be positive or None")

    @property
    def ledger_db(self) -> Path:
        return (
            self.decision_root
            if self.decision_root.is_file()
            else self.decision_root / "ledger" / "shadow-decisions.sqlite3"
        )

    @property
    def outcome_policy(self) -> OutcomeObservationPolicyV1:
        source = {} if self.watch_price_db is None else {"source_priority": WATCH_TARGET_SOURCES_V1}
        return OutcomeObservationPolicyV1(
            horizons_seconds=self.capture_policy.horizons_seconds,
            reference_tolerance_seconds=self.capture_policy.reference_tolerance_seconds,
            target_tolerance_seconds=self.capture_policy.target_tolerance_seconds,
            **source,
        )

    @property
    def dataset_policy(self) -> CalibrationDatasetBuildPolicyV1:
        return CalibrationDatasetBuildPolicyV1(
            included_horizons=self.capture_policy.horizons_seconds,
        )


class ProspectiveEvidenceCaptureV1:
    """Coordinates read-only discovery, append-only outcomes and rebuilds."""

    execution_enabled = False
    shadow_only = True

    def __init__(
        self, *, root: str | Path, config: ProspectiveCaptureConfigV1,
        allow_test_root: bool = False, clock: Callable[[], str] = _utc_now,
        monotonic: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.root = validate_prospective_capture_root_v1(
            root, allow_test_root=allow_test_root,
        )
        self.paths = ProspectiveCapturePathsV1.from_root(self.root)
        self.config = config
        self.clock = clock
        self.monotonic = monotonic
        self.sleep = sleep
        self.run_id = self.root.name
        self.started_at_utc: str | None = None
        self._source_before: dict[str, dict[str, Any]] = {}
        self._closed = False
        self._last_stop_reason: str | None = None
        self._lock = RuntimeLock(self.paths.writer_lock)
        self._ledger: ShadowDecisionLedgerReaderV1 | None = None
        self._evidence: FusedMarketEvidenceReaderV1 | None = None
        self._watch_evidence: AdmittedWatchPriceReaderV1 | None = None
        self._outcomes: OutcomeObservationStoreV1 | None = None
        self._state: ProspectiveCaptureStateStoreV1 | None = None
        self._phase_seconds: dict[str, float] = {}
        self._summary = ProspectiveCaptureSummaryV1(config.capture_policy.horizons_seconds)
        self._should_yield: Callable[[], bool] | None = None
        self._cycle_work: _CaptureCycleWork | None = None

    def _yield_if_needed(self) -> None:
        if self._should_yield is not None and self._should_yield():
            raise _CaptureCycleYield

    @contextmanager
    def _phase(self, name: str):
        started = time.perf_counter()
        try:
            yield
        finally:
            elapsed = time.perf_counter() - started
            self._phase_seconds[name] = self._phase_seconds.get(name, 0.0) + elapsed

    def _latest_observation(self, task_id):
        with self._phase("decode"):
            return self.outcomes.latest_for_task(task_id)

    def __enter__(self) -> "ProspectiveEvidenceCaptureV1":
        self.start()
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close(clean_shutdown=exc_type is None, verify_sources=exc_type is None)

    @property
    def ledger(self) -> ShadowDecisionLedgerReaderV1:
        if self._ledger is None:
            raise RuntimeError("prospective capture is not started")
        return self._ledger

    @property
    def evidence(self) -> FusedMarketEvidenceReaderV1:
        if self._evidence is None:
            raise RuntimeError("prospective capture is not started")
        return self._evidence

    @property
    def outcomes(self) -> OutcomeObservationStoreV1:
        if self._outcomes is None:
            raise RuntimeError("prospective capture is not started")
        return self._outcomes

    @property
    def state(self) -> ProspectiveCaptureStateStoreV1:
        if self._state is None:
            raise RuntimeError("prospective capture is not started")
        return self._state

    def _fingerprints(self) -> dict[str, dict[str, Any]]:
        fingerprints = {
            "decision_ledger": _sqlite_fingerprint(self.config.ledger_db),
            "fused_snapshots": _sqlite_fingerprint(self.config.fused_db),
        }
        if self.config.watch_price_db is not None:
            fingerprints["watch_prices"] = _sqlite_fingerprint(self.config.watch_price_db)
        return fingerprints

    def start(self) -> None:
        if self._state is not None:
            return
        if EXECUTION_ENABLED or not SHADOW_ONLY or self.execution_enabled:
            raise RuntimeError("FORBIDDEN_EXECUTION_CAPABILITY")
        if not self.config.ledger_db.is_file():
            raise ValueError("decision ledger is missing")
        if not self.config.fused_db.is_file():
            raise ValueError("canonical fused snapshot store is missing")
        self._lock.acquire()
        try:
            self.root.mkdir(parents=True, exist_ok=True)
            self._ledger = ShadowDecisionLedgerReaderV1(self.config.ledger_db)
            # Bounded at start: rows after the runtime's persisted verified
            # anchor (full pass without one).  The whole chain is re-verified
            # by drain/finalization/dataset builds/replay.
            verification = self._ledger.verify_from_persisted_anchor()
            if verification.status.value != "VALID":
                raise ValueError("DECISION_LEDGER_INVALID")
            self._evidence = FusedMarketEvidenceReaderV1(self.config.fused_db, strict_evidence=self.config.strict_evidence)
            if self.config.watch_price_db is not None:
                self._watch_evidence = AdmittedWatchPriceReaderV1(self.config.watch_price_db)
            self._outcomes = OutcomeObservationStoreV1(self.paths.outcome_db)
            # Bounded restart check (contiguous sequences + the newest rows
            # fully decoded).  Every record is fully decoded again at close:
            # final_report -> _sufficiency_report -> observations().
            self._outcomes.verify_bounded_consistency()
            self._state = ProspectiveCaptureStateStoreV1(
                self.paths.capture_state_db, run_id=self.run_id,
                policy=self.config.capture_policy,
            )
            # Establish the physical baseline only after SQLite has completed
            # read-only WAL recovery/attachment during source preflight.
            self._source_before = self._fingerprints()
            self.started_at_utc = self.clock()
            metadata = {
                "schema_version": PROSPECTIVE_CAPTURE_RUNTIME_SCHEMA_V1,
                "run_id": self.run_id, "pid": os.getpid(),
                "started_at_utc": self.started_at_utc,
                "code_head": self.config.code_head,
                "decision_root": str(self.config.decision_root),
                "ledger_db": str(self.config.ledger_db),
                "fused_db": str(self.config.fused_db),
                "outcome_root": str(self.paths.outcome_root),
                "calibration_dataset_root": str(self.paths.calibration_root),
                "capture_policy": self.config.capture_policy.to_dict(),
                "capture_policy_digest": self.config.capture_policy.policy_digest,
                "outcome_policy_digest": self.config.outcome_policy.policy_digest,
                "dataset_policy_digest": self.config.dataset_policy.policy_digest,
                "readiness_policy": self.config.readiness_policy.to_dict(),
                "source_fingerprints_before": self._source_before,
                "sources_opened_read_only": True,
                "require_source_immutability": self.config.require_source_immutability,
                "shadow_only": True, "execution_enabled": False,
            }
            _atomic_json(self.paths.start_metadata, metadata)
            _atomic_json(self.paths.pid_metadata, {
                "schema_version": PROSPECTIVE_CAPTURE_RUNTIME_SCHEMA_V1,
                "run_id": self.run_id, "pid": os.getpid(),
                "started_at_utc": self.started_at_utc,
                "status": "RUNNING", "actual_stop_utc": None,
                "exit_code": None, "stop_reason": None,
                "execution_enabled": False,
            })
        except BaseException:
            self._close_resources()
            self._lock.release()
            raise

    def _discover(
        self, boundary: str, *, failpoint: str | None = None,
        work: _CaptureCycleWork | None = None, closing: bool = False,
    ) -> tuple[int, int]:
        work = work if work is not None else _CaptureCycleWork(boundary)
        if work.discovery is None:
            work.discovery = deque(self.ledger.entries_page_after(
                self.state.cursor_sequence,
                self.config.capture_policy.max_decisions_discovered_per_cycle,
            ))
        entries = work.discovery
        if not entries:
            return work.decisions_discovered, work.horizons_scheduled
        limit = self.config.capture_policy.max_scheduled_pending
        pending = self.state.scheduler_pending_count
        if closing:
            counts = self.state.close_task_counts(boundary)
            # Work whose next eligible boundary lies beyond the seal keeps
            # its task identity but needs no scheduling slot in this close.
            pending -= counts["future_horizons"] + counts["open_evidence_windows"]
        capacity = limit - pending
        while entries:
            self._yield_if_needed()
            if capacity < len(self.config.capture_policy.horizons_seconds):
                work.scheduler_pending_when_discovery_blocked = limit - capacity
                entries.clear()
                break
            entry = entries.popleft()
            inserted = self.state.discover_entry(
                entry, policy=self.config.capture_policy, now_utc=boundary,
                _failpoint=(
                    "AFTER_SCHEDULE_INSERT"
                    if failpoint == "AFTER_SCHEDULE_INSERT" and work.decisions_discovered == 0 else None
                ),
            )
            work.decisions_discovered += 1
            work.horizons_scheduled += inserted
            capacity -= inserted
            if failpoint == "AFTER_DECISION_DISCOVERY":
                raise ProspectiveCaptureCrashInjectionV1(failpoint)
        return work.decisions_discovered, work.horizons_scheduled

    def _verify_close_tasks(self, boundary: str, ledger_head: int) -> None:
        """Bind every scheduled horizon to its exact ledger and outcome identities."""
        policy = self.config.capture_policy
        path = self.paths.capture_state_db.resolve().as_uri()
        with close_resource(sqlite3.connect(f"{path}?mode=ro", uri=True)) as db:
            db.execute("ATTACH DATABASE ? AS ledger", (f"{self.config.ledger_db.resolve().as_uri()}?mode=ro",))
            db.execute("ATTACH DATABASE ? AS outcomes", (f"{self.paths.outcome_db.resolve().as_uri()}?mode=ro",))
            rows = db.execute("""
                SELECT t.task_id,t.ledger_entry_id,t.horizon_seconds,
                       t.decision_evaluated_at_utc,t.target_at_utc,t.policy_digest,
                       t.state,t.observation_id,r.next_at,d.sequence,
                       o.status,o.evaluation_boundary_utc,s.last_observation_id,s.state
                FROM prospective_capture_task_v1 t
                LEFT JOIN prospective_capture_retry_v1 r ON r.task_id=t.task_id
                LEFT JOIN ledger.shadow_decision_ledger_v1 d ON d.sequence=t.ledger_sequence
                    AND d.ledger_entry_id=t.ledger_entry_id AND d.evaluation_id=t.evaluation_id
                    AND d.evaluated_at_utc=t.decision_evaluated_at_utc
                    AND d.chain=t.chain AND d.network=t.network AND d.token_address=t.token_address
                    AND d.analytical_decision=t.analytical_decision AND d.risk_decision=t.risk_decision
                LEFT JOIN outcomes.outcome_observation_v1 o ON o.observation_id=t.observation_id
                    AND o.ledger_entry_id=t.ledger_entry_id AND o.horizon_seconds=t.horizon_seconds
                    AND o.evaluation_id=t.evaluation_id AND o.chain=t.chain
                    AND o.network=t.network AND o.token_address=t.token_address
                    AND o.decision=t.analytical_decision AND o.risk_decision=t.risk_decision
                    AND o.sequence=(SELECT MAX(seq.sequence) FROM outcomes.outcome_observation_v1 seq
                        WHERE seq.ledger_entry_id=t.ledger_entry_id AND seq.horizon_seconds=t.horizon_seconds)
                LEFT JOIN outcomes.outcome_observation_task_v1 s ON s.ledger_entry_id=t.ledger_entry_id
                    AND s.horizon_seconds=t.horizon_seconds AND s.policy_digest=?
                ORDER BY t.ledger_sequence,t.horizon_seconds,t.task_id
            """, (self.config.outcome_policy.policy_digest,))
            seen = 0
            horizons = tuple(sorted(policy.horizons_seconds))
            for (task_id, entry_id, horizon, evaluated_at, target, digest, state, observation_id,
                 retry_at, sequence, outcome_status, observed_at, latest_id, outcome_state) in rows:
                self._yield_if_needed()
                position, index = divmod(seen, len(horizons))
                seen += 1
                expected_target = canonical_utc((parse_utc(evaluated_at) + timedelta(seconds=horizon)).isoformat())
                if (sequence != position + 1 or horizon != horizons[index] or evaluated_at > boundary
                        or digest != policy.policy_digest or target != expected_target
                        or task_id != prospective_capture_task_id_v1(entry_id, horizon, digest)):
                    raise ValueError("CLOSE_CAPTURE_SCHEDULE_MISMATCH")
                if state in ("WAITING_REFERENCE", "WAITING_HORIZON"):
                    window_end = canonical_utc((parse_utc(target) + timedelta(
                        seconds=policy.target_tolerance_seconds)).isoformat())
                    if (retry_at not in (target, window_end) or retry_at <= boundary
                            or observation_id is not None or latest_id is not None):
                        raise ValueError("CLOSE_CAPTURE_DEFERRED_PROOF_INVALID")
                elif (observation_id is None or observation_id != latest_id or observed_at is None
                      or not target <= observed_at <= boundary
                      or (state == "MISSING_INPUT" and (outcome_status, outcome_state) != ("MISSING_INPUT", "MISSING_INPUT"))
                      or (state != "MISSING_INPUT" and (state not in ("OUTCOME_RECORDED", "DATASET_RECORDED")
                          or outcome_status not in ("COMPLETE", "PARTIAL", "NOT_APPLICABLE")
                          or outcome_state != "RECORDED"))):
                    raise ValueError("CLOSE_CAPTURE_TERMINAL_PROOF_INVALID")
            if seen != ledger_head * len(horizons):
                raise ValueError("CLOSE_CAPTURE_SCHEDULE_MISMATCH")
            self._yield_if_needed()
            orphan = db.execute("""
                SELECT 1 FROM outcomes.outcome_observation_v1 o
                LEFT JOIN prospective_capture_task_v1 t ON t.ledger_entry_id=o.ledger_entry_id
                    AND t.horizon_seconds=o.horizon_seconds AND t.evaluation_id=o.evaluation_id
                WHERE t.task_id IS NULL OR o.evaluation_boundary_utc>?
                LIMIT 1
            """, (boundary,)).fetchone()
            if orphan is not None:
                raise ValueError("CLOSE_CAPTURE_OUTCOME_OUTSIDE_SCHEDULE")

    def _outcome_task(self, task, boundary: str):
        return self.outcomes.schedule(
            ledger_entry_id=task.ledger_entry_id,
            evaluation_id=task.evaluation_id, chain=task.chain,
            network=task.network, token_address=task.token_address,
            horizon_seconds=task.horizon_seconds,
            target_at_utc=task.target_at_utc,
            policy=self.config.outcome_policy, now_utc=boundary,
        )

    def _reconcile_committed_outcomes(self, boundary: str) -> int:
        eligible = {ProspectiveCaptureStateV1.DISCOVERED, ProspectiveCaptureStateV1.WAITING_REFERENCE,
                    ProspectiveCaptureStateV1.WAITING_HORIZON, ProspectiveCaptureStateV1.OBSERVABLE,
                    ProspectiveCaptureStateV1.OUTCOME_RECORDED}
        candidates = {task.task_id: task for task in self.state.tasks(states=(ProspectiveCaptureStateV1.DISCOVERED,))}
        saved_cursor = cursor = self.state.observation_cursor
        head = self.outcomes.observation_head
        while cursor < head:
            self._yield_if_needed()
            headers = self.outcomes.observation_headers_after(cursor, head)
            for sequence, entry, horizon, observation_id, _ in headers:
                task = self.state.task_for_outcome(entry, horizon)
                if task is not None and task.state in eligible and task.observation_id != observation_id:
                    candidates[task.task_id] = task
            cursor = headers[-1][0]
        reconciled = 0
        for task in sorted(candidates.values(), key=lambda item: (item.ledger_sequence, item.horizon_seconds, item.task_id)):
            self._yield_if_needed()
            outcome_task = self._outcome_task(task, boundary)
            latest_id = self.outcomes.latest_observation_id(task.ledger_entry_id, task.horizon_seconds)
            if latest_id is None or task.observation_id == latest_id:
                continue
            observation = self._latest_observation(outcome_task.task_id)
            state = (
                ProspectiveCaptureStateV1.MISSING_INPUT
                if observation.status is OutcomeObservationStatusV1.MISSING_INPUT
                else ProspectiveCaptureStateV1.FAILED
                if observation.status is OutcomeObservationStatusV1.INVALID
                else ProspectiveCaptureStateV1.OUTCOME_RECORDED
            )
            self.state.set_state(
                task.task_id, state, now_utc=boundary,
                reason_code="COMMITTED_OUTCOME_RECONCILED",
                observation_id=observation.observation_id,
                error_code=(
                    observation.reason_codes[0]
                    if state in {ProspectiveCaptureStateV1.MISSING_INPUT,
                                 ProspectiveCaptureStateV1.FAILED}
                    and observation.reason_codes else None
                ),
            )
            reconciled += 1
        if head > saved_cursor:
            self.state.save_observation_cursor(head)
        return reconciled

    def _refresh_evidence_retries(self, boundary: str) -> None:
        cursor = self.state.fused_cursor(boundary)
        head = self.evidence.snapshot_head
        policy = self.config.outcome_policy
        chains = self.evidence.snapshot_chains()
        page_size = 128 if self._should_yield is not None else 1024
        while True:
            self._yield_if_needed()
            rows = self.evidence.snapshot_changes_after(cursor, head, limit=page_size)
            self.state.apply_fused_changes(rows, boundary, tolerance=(
                policy.reference_tolerance_seconds, policy.target_tolerance_seconds,
            ), chain_names=chains)
            if not rows or rows[-1][0] >= head:
                break
            cursor = rows[-1][0]
        if self._watch_evidence is not None:
            cursor = self.state.watch_price_cursor(boundary)
            while True:
                self._yield_if_needed()
                rows = self._watch_evidence.changes_after(cursor, boundary, limit=page_size)
                if not rows:
                    break
                self.state.apply_watch_price_changes(rows, boundary, tolerance_seconds=policy.target_tolerance_seconds)
                cursor = rows[-1][0]

    def _selected_points(self, task, boundary: str):
        policy = self.config.outcome_policy
        reference = self.evidence.first_at_or_after(
            chain=task.chain, network=task.network,
            token_address=task.token_address,
            at_utc=task.decision_evaluated_at_utc,
            tolerance_seconds=policy.reference_tolerance_seconds,
            available_through_utc=boundary,
        )
        target = select_target_evidence_v1(
            self.evidence, self._watch_evidence,
            chain=task.chain, network=task.network,
            token_address=task.token_address, at_utc=task.target_at_utc,
            tolerance_seconds=policy.target_tolerance_seconds,
            available_through_utc=boundary,
        )
        return reference, target

    def _refresh_waiting_states(self, work: _CaptureCycleWork) -> None:
        boundary = work.boundary
        boundary_dt = parse_utc(boundary)
        with self.state.retry_updates() as schedule_retry:
            for task in self.state.retry_tasks(boundary, missing=False):
                self._yield_if_needed()
                reference, target = self._selected_points(task, boundary)
                target_at = parse_utc(task.target_at_utc)
                target_window_end = target_at + timedelta(
                    seconds=self.config.capture_policy.target_tolerance_seconds
                )
                if reference is None and boundary_dt < target_window_end:
                    state = ProspectiveCaptureStateV1.WAITING_REFERENCE
                    reason = "REFERENCE_NOT_YET_DURABLE"
                    next_at = (task.decision_evaluated_at_utc if boundary < task.decision_evaluated_at_utc
                               else canonical_utc(target_window_end.isoformat()))
                elif boundary_dt < target_at:
                    state = ProspectiveCaptureStateV1.WAITING_HORIZON
                    reason = "HORIZON_NOT_REACHED"
                    next_at = task.target_at_utc
                elif target is None and boundary_dt < target_window_end:
                    state = ProspectiveCaptureStateV1.WAITING_HORIZON
                    reason = "TARGET_WINDOW_OPEN"
                    next_at = canonical_utc(target_window_end.isoformat())
                else:
                    state = ProspectiveCaptureStateV1.OBSERVABLE
                    reason = "OUTCOME_DUE"
                    next_at = None
                work.state_changes += self.state.set_state(
                    task.task_id, state, now_utc=boundary, reason_code=reason,
                )
                schedule_retry(task.task_id, next_at)

    def _requeue_late_evidence(self, work: _CaptureCycleWork, cycle: int) -> None:
        boundary = work.boundary
        with self.state.retry_updates() as schedule_retry:
            for task in self.state.retry_tasks(boundary, missing=True):
                self._yield_if_needed()
                reference, target = self._selected_points(task, boundary)
                if reference is None or target is None:
                    window_end = canonical_utc((parse_utc(task.target_at_utc) + timedelta(
                        seconds=self.config.capture_policy.target_tolerance_seconds,
                    )).isoformat())
                    next_at = min((at for at in (task.decision_evaluated_at_utc, task.target_at_utc, window_end)
                                   if at > boundary), default=None)
                    schedule_retry(task.task_id, next_at)
                    continue
                outcome_task = self._outcome_task(task, boundary)
                self.outcomes.requeue_missing(
                    task_id=outcome_task.task_id, boundary_utc=boundary,
                )
                self.state.set_state(
                    task.task_id, ProspectiveCaptureStateV1.OBSERVABLE,
                    now_utc=boundary, reason_code="LATE_EVIDENCE_AVAILABLE",
                    error_code=None,
                )
                self._warn(
                    cycle, ProspectiveCaptureWarningCodeV1.OUTCOME_LATE, boundary,
                    {"task_id": task.task_id, "ledger_entry_id": task.ledger_entry_id,
                     "horizon_seconds": task.horizon_seconds},
                )
                work.late_outcomes_requeued += 1

    def _warn(
        self, cycle: int, code: ProspectiveCaptureWarningCodeV1,
        at_utc: str, detail: dict[str, Any],
    ) -> bool:
        emitted = self.state.emit_warning(
            cycle=cycle, code=code.value, emitted_at_utc=at_utc, detail=detail,
            cooldown_cycles=self.config.capture_policy.warning_cooldown_cycles,
        )
        if emitted:
            self.paths.warnings_jsonl.parent.mkdir(parents=True, exist_ok=True)
            with self.paths.warnings_jsonl.open("a", encoding="utf-8", newline="\n") as stream:
                stream.write(json.dumps({
                    "schema_version": PROSPECTIVE_CAPTURE_RUNTIME_SCHEMA_V1,
                    "cycle": cycle, "code": code.value,
                    "emitted_at_utc": canonical_utc(at_utc), "detail": detail,
                }, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n")
        return emitted

    def _process_ready(
        self, work: _CaptureCycleWork, cycle: int, *, failpoint: str | None = None,
    ) -> None:
        boundary = work.boundary
        # Re-selecting after a yield would rotate from the newly committed
        # last token and change the order of the remaining round-robin work.
        if work.ready is None:
            work.ready = deque(self.state.ready_tasks(
                limit=self.config.capture_policy.max_observations_per_cycle,
            ))
        tasks = work.ready
        while tasks:
            self._yield_if_needed()
            task = tasks.popleft()
            work.attempts += 1
            entry = self.ledger.get_by_entry_id(task.ledger_entry_id)
            if entry is None:
                self.state.set_state(
                    task.task_id, ProspectiveCaptureStateV1.FAILED,
                    now_utc=boundary, reason_code="LEDGER_ENTRY_MISSING",
                    error_code="LEDGER_ENTRY_MISSING", increment_attempt=True,
                )
                continue
            outcome_task = self._outcome_task(task, boundary)
            self.outcomes.start_attempt(outcome_task.task_id, now_utc=boundary)
            previous = self._latest_observation(outcome_task.task_id)
            observation = observe_decision_outcome_v1(
                entry, horizon_seconds=task.horizon_seconds,
                evidence=self.evidence, evaluation_boundary_utc=boundary,
                recorded_at_utc=boundary, policy=self.config.outcome_policy,
                watch_evidence=self._watch_evidence,
                supersedes_observation_id=(
                    None if previous is None else previous.observation_id
                ),
            )
            try:
                with self._phase("record"):
                    self.outcomes.record(
                        outcome_task.task_id, observation,
                        _failpoint=(
                            "AFTER_OUTCOME_APPEND"
                            if failpoint == "AFTER_OUTCOME_APPEND" and work.outcomes_recorded == 0 else None
                        ),
                    )
            except OutcomeObservationCrashInjectionV1 as exc:
                raise ProspectiveCaptureCrashInjectionV1(str(exc)) from exc
            if failpoint == "BEFORE_CAPTURE_STATE_COMMIT" and work.outcomes_recorded == 0:
                raise ProspectiveCaptureCrashInjectionV1(failpoint)
            replay = replay_decision_outcome_v1(
                observation, entry, evidence=self.evidence,
                policy=self.config.outcome_policy,
                watch_evidence=self._watch_evidence,
            )
            if (
                observation.status is not OutcomeObservationStatusV1.MISSING_INPUT
                and replay.status is not OutcomeReplayStatusV1.MATCH
            ):
                self._warn(
                    cycle, ProspectiveCaptureWarningCodeV1.OUTCOME_REPLAY_DIVERGED,
                    boundary, {"observation_id": observation.observation_id,
                               "replay_status": replay.status.value},
                )
                raise ValueError("OUTCOME_REPLAY_DIVERGED")
            if observation.status is OutcomeObservationStatusV1.MISSING_INPUT:
                state = ProspectiveCaptureStateV1.MISSING_INPUT
                warning = (
                    ProspectiveCaptureWarningCodeV1.REFERENCE_MISSING
                    if "REFERENCE_EVIDENCE_MISSING" in observation.reason_codes
                    else ProspectiveCaptureWarningCodeV1.OUTCOME_MISSING
                )
                self._warn(
                    cycle, warning, boundary,
                    {"task_id": task.task_id,
                     "reason_codes": list(observation.reason_codes)},
                )
            elif observation.status is OutcomeObservationStatusV1.INVALID:
                state = ProspectiveCaptureStateV1.FAILED
            else:
                state = ProspectiveCaptureStateV1.OUTCOME_RECORDED
            self.state.set_state(
                task.task_id, state, now_utc=boundary,
                reason_code="OUTCOME_APPENDED",
                observation_id=observation.observation_id,
                error_code=(
                    observation.reason_codes[0]
                    if state in {ProspectiveCaptureStateV1.MISSING_INPUT,
                                 ProspectiveCaptureStateV1.FAILED}
                    and observation.reason_codes else None
                ),
                increment_attempt=True,
            )
            self.state.note_scheduled_token(task.token_address)
            work.outcomes_recorded += 1
            failpoint = None

    def _build_dataset(
        self, boundary: str, cycle: int, *, failpoint: str | None = None,
        force: bool = False,
    ) -> dict[str, Any] | None:
        if not self.config.dataset_builds_enabled:
            return None
        interval = self.config.dataset_build_interval_seconds
        if interval is not None and not force:
            last_build = self.state.last_dataset_build_at_utc()
            if last_build is not None and (
                parse_utc(boundary) - parse_utc(last_build)
            ).total_seconds() < interval:
                return None
        observation_count = self.outcomes.observation_head
        if observation_count == self.state.last_dataset_observation_count:
            return None
        build_number = self.state.next_dataset_build_number
        build_root = self.paths.calibration_root / f"build-{build_number:06d}"
        try:
            result = build_calibration_dataset_v1(
                CalibrationDatasetBuildConfigV1(
                    self.config.decision_root, self.paths.outcome_root, build_root,
                    self.config.code_head, boundary, self.config.dataset_policy,
                    allow_source_growth=not self.config.require_source_immutability,
                ),
                allow_test_root=True,
            )
        except BaseException as exc:
            self._warn(
                cycle, ProspectiveCaptureWarningCodeV1.DATASET_AUDIT_FAILED,
                boundary, {"error_type": type(exc).__name__, "build_number": build_number},
            )
            raise
        if result.get("status") != "COMPLETE" or result.get("audit_status") != "VALID":
            self._warn(
                cycle, ProspectiveCaptureWarningCodeV1.DATASET_AUDIT_FAILED,
                boundary, {"result": result, "build_number": build_number},
            )
            raise ValueError("DATASET_AUDIT_FAILED")
        if failpoint == "AFTER_DATASET_BUILD":
            raise ProspectiveCaptureCrashInjectionV1(failpoint)
        number = self.state.register_dataset_build(
            build_id=result["build_id"], root=str(build_root),
            dataset_digest=result["dataset_digest"],
            row_count=int(result["stored_rows"]),
            observation_count=observation_count, created_at_utc=boundary,
            _failpoint=(
                "BEFORE_FINAL_STATE_COMMIT"
                if failpoint == "BEFORE_FINAL_STATE_COMMIT" else None
            ),
        )
        reference = {
            "schema_version": PROSPECTIVE_CAPTURE_RUNTIME_SCHEMA_V1,
            "build_number": number, "build_id": result["build_id"],
            "root": str(build_root), "dataset_digest": result["dataset_digest"],
            "rows": int(result["stored_rows"]), "created_at_utc": boundary,
        }
        _atomic_json(self.paths.latest_dataset_reference, reference)
        return reference

    def _full_sufficiency_counts(self, boundary: str):
        tasks = self.state.tasks()
        with self._phase("decode"):
            observations = {
                value.observation_id: value for value in self.outcomes.observations()
            }
        per_horizon: dict[str, dict[str, Any]] = {}
        for horizon in self.config.capture_policy.horizons_seconds:
            selected = [task for task in tasks if task.horizon_seconds == horizon]
            due = [task for task in selected if parse_utc(task.target_at_utc) <= parse_utc(boundary)]
            latest = [observations[task.observation_id] for task in selected
                      if task.observation_id in observations]
            counts = Counter(item.status.value for item in latest)
            covered = counts["COMPLETE"] + counts["PARTIAL"]
            per_horizon[str(horizon)] = {
                "scheduled": len(selected), "due": len(due),
                "complete": counts["COMPLETE"], "partial": counts["PARTIAL"],
                "missing": counts["MISSING_INPUT"],
                "coverage_ratio": 0.0 if not due else covered / len(due),
                "unique_tokens": len({task.token_address for task in selected}),
                "unique_decisions": len({task.ledger_entry_id for task in selected}),
            }
        dates = sorted({task.decision_evaluated_at_utc[:10] for task in tasks})
        return per_horizon, {
                "unique_decisions": len({task.ledger_entry_id for task in tasks}),
                "unique_tokens": len({task.token_address for task in tasks}),
                "unique_evaluation_days": len(dates),
                "temporal_range": {
                    "first_day": None if not dates else dates[0],
                    "last_day": None if not dates else dates[-1],
                },
                "decision_distribution": dict(sorted(Counter(
                    task.analytical_decision for task in {
                        task.ledger_entry_id: task for task in tasks
                    }.values()
                ).items())),
                "risk_distribution": dict(sorted(Counter(
                    task.risk_decision for task in {
                        task.ledger_entry_id: task for task in tasks
                    }.values()
                ).items())),
        }

    def _sufficiency_report(self, boundary: str, *, full_audit: bool = False) -> dict[str, Any]:
        per_horizon, totals = (self._full_sufficiency_counts(boundary) if full_audit
                               else self._summary.sufficiency())
        report = {
            "schema_version": DATA_SUFFICIENCY_REPORT_SCHEMA_V1,
            "recorded_at_utc": boundary, "run_id": self.run_id,
            "by_horizon": per_horizon,
            "global": totals,
            "calibration_readiness": {
                "verdict": None, "policy": self.config.readiness_policy.to_dict(),
                "note": "metrics only; no thresholds are active",
            },
        }
        _atomic_json(self.paths.sufficiency_report, report)
        return report

    def _health_warnings(
        self, payload: dict[str, Any], cycle: int, boundary: str,
    ) -> None:
        width = self.config.capture_policy.warning_repeat_cycles
        recent = (*self.state.telemetry(limit=width - 1), payload)
        if len(recent) < width:
            return
        backlog = [int(item["scheduler_backlog"]) for item in recent]
        outcomes = [int(item["outcomes_recorded_total"]) for item in recent]
        if backlog[-1] and len(set(outcomes)) == 1:
            self._warn(
                cycle, ProspectiveCaptureWarningCodeV1.CAPTURE_NO_PROGRESS,
                boundary, {"scheduler_backlog": backlog[-1]},
            )
        if all(new > old for old, new in zip(backlog, backlog[1:])):
            self._warn(
                cycle, ProspectiveCaptureWarningCodeV1.CAPTURE_BACKLOG_GROWING,
                boundary, {"backlog_series": backlog},
            )

    def cycle(
        self, *, boundary_utc: str | None = None,
        force_dataset: bool = False,
        _failpoint: str | None = None,
        should_abort: Callable[[], bool] | None = None,
        should_yield: Callable[[], bool] | None = None,
        closing: bool = False,
    ) -> dict[str, Any]:
        self._should_yield = should_yield
        yielded = False
        try:
            return self._cycle(boundary_utc=boundary_utc, force_dataset=force_dataset,
                               _failpoint=_failpoint, should_abort=should_abort, closing=closing)
        except _CaptureCycleYield:
            yielded = True
            return {"deadline_reached": True}
        finally:
            self._should_yield = None
            if not yielded:
                self._cycle_work = None

    def _cycle(
        self, *, boundary_utc: str | None, force_dataset: bool, _failpoint: str | None,
        should_abort: Callable[[], bool] | None, closing: bool,
    ) -> dict[str, Any]:
        boundary = canonical_utc(boundary_utc or self.clock())
        if self._cycle_work is None or self._cycle_work.boundary != boundary:
            cycle = self.state.next_cycle()
            self._cycle_work = _CaptureCycleWork(boundary)
        else:
            # A yielded drain retains the same selection, quota and cycle ID.
            cycle = self.state.cycle
        work = self._cycle_work
        started = self.monotonic()
        self._phase_seconds = dict.fromkeys((
            "discovery", "sufficiency", "missing_reexamination", "decode", "record", "reconcile",
            "waiting", "ready", "dataset", "stats",
        ), 0.0)
        def check_abort() -> None:
            if should_abort is not None and should_abort():
                raise RuntimeError("CAPTURE_CYCLE_ABORTED")
            self._yield_if_needed()

        check_abort()
        with self._phase("discovery"):
            decisions, schedules = self._discover(boundary, failpoint=_failpoint, work=work,
                                                  closing=closing)
        check_abort()
        with self._phase("reconcile"):
            reconciled = self._reconcile_committed_outcomes(boundary)
        check_abort()
        with self._phase("waiting"):
            self._refresh_evidence_retries(boundary)
            self._refresh_waiting_states(work)
        check_abort()
        with self._phase("missing_reexamination"):
            self._requeue_late_evidence(work, cycle)
        check_abort()
        with self._phase("ready"):
            self._process_ready(work, cycle, failpoint=_failpoint)
        check_abort()
        close_work = {}
        if closing:
            cursor = self.state.cursor_sequence
            entry = next(iter(self.ledger.entries_page_after(cursor - 1, 1)), None) if cursor else None
            head, head_hash = self.ledger.head_position()
            if cursor > head or (cursor and (
                entry is None or entry.sequence != cursor or entry.ledger_entry_id != self.state.cursor_entry_id
            )):
                raise ValueError("CLOSE_CAPTURE_CURSOR_MISMATCH")
            counts = self.state.close_task_counts(boundary)
            complete = cursor == head and counts["due"] == counts["failed"] == 0
            if complete:
                self._verify_close_tasks(boundary, head)
            close_work = {"close_work": {
                "ledger_head_sequence": head, "ledger_head_hash": head_hash,
                "undiscovered": head - cursor, **counts,
            }}
        with self._phase("dataset"):
            dataset = (self._build_dataset(boundary, cycle, failpoint=_failpoint, force=force_dataset)
                       if not closing or complete else None)
        check_abort()
        with self._phase("stats"):
            try:
                self._summary.refresh(self.state, self.outcomes, boundary)
            except BaseException:
                self._summary = ProspectiveCaptureSummaryV1(self.config.capture_policy.horizons_seconds)
                raise
            stats = self._summary.stats(self.state)
            outcome_counts = dict(self._summary.outcome_counts)
        with self._phase("sufficiency"):
            sufficiency = self._sufficiency_report(boundary)
        check_abort()
        policy = self.config.capture_policy
        payload = {
            "schema_version": PROSPECTIVE_CAPTURE_RUNTIME_SCHEMA_V1,
            "run_id": self.run_id, "cycle": cycle,
            "recorded_at_utc": boundary,
            "decisions_discovered_this_cycle": decisions,
            "horizons_scheduled_this_cycle": schedules,
            "state_changes_this_cycle": work.state_changes,
            "reconciled_this_cycle": reconciled,
            "late_outcomes_requeued_this_cycle": work.late_outcomes_requeued,
            "outcomes_recorded_this_cycle": work.outcomes_recorded,
            "capture_limits": {
                "max_observations_per_cycle": policy.max_observations_per_cycle,
                "attempts_this_cycle": work.attempts,
                "attempt_limit_reached": work.attempts == policy.max_observations_per_cycle,
                "max_scheduled_pending": policy.max_scheduled_pending,
                "scheduler_pending_at_cycle_end": self._summary.scheduler_pending,
                "discovery_blocked_by_pending_limit": work.scheduler_pending_when_discovery_blocked is not None,
                "scheduler_pending_when_discovery_blocked": work.scheduler_pending_when_discovery_blocked,
            },
            "outcomes_recorded_total": sum(outcome_counts.values()),
            "outcome_counts_by_status": outcome_counts,
            "dataset_rebuilt": dataset is not None,
            "dataset_rows": 0 if dataset is None else dataset["rows"],
            "outcome_coverage": {
                horizon: values["coverage_ratio"]
                for horizon, values in sufficiency["by_horizon"].items()
            },
            "cycle_latency_ms": round((self.monotonic() - started) * 1000.0, 6),
            "phase_latency_ms": {name: round(seconds * 1000.0, 6)
                                 for name, seconds in self._phase_seconds.items()},
            **stats, **close_work,
            "shadow_only": True, "execution_enabled": False,
        }
        self._health_warnings(payload, cycle, boundary)
        self.state.append_telemetry(
            cycle=cycle, recorded_at_utc=boundary, payload=payload,
        )
        self.paths.telemetry_jsonl.parent.mkdir(parents=True, exist_ok=True)
        with self.paths.telemetry_jsonl.open("a", encoding="utf-8", newline="\n") as stream:
            stream.write(json.dumps(
                payload, sort_keys=True, separators=(",", ":"), allow_nan=False,
            ) + "\n")
        return payload

    def run(
        self, *, duration_seconds: float | None = None,
        max_cycles: int | None = None, cycle_interval_seconds: float = 0.0,
    ) -> dict[str, Any]:
        if (duration_seconds is None) == (max_cycles is None):
            raise ValueError("exactly one bounded stop condition is required")
        if duration_seconds is not None and duration_seconds <= 0:
            raise ValueError("duration must be positive")
        if max_cycles is not None and max_cycles < 1:
            raise ValueError("max cycles must be positive")
        if cycle_interval_seconds < 0:
            raise ValueError("cycle interval cannot be negative")
        started = self.monotonic()
        start_metadata = json.loads(
            self.paths.start_metadata.read_text(encoding="utf-8")
        )
        start_metadata.update({
            "planned_duration_seconds": duration_seconds,
            "max_cycles": max_cycles,
            "cycle_interval_seconds": cycle_interval_seconds,
        })
        _atomic_json(self.paths.start_metadata, start_metadata)
        cycles = 0
        stop_reason = "DURATION_REACHED"
        while True:
            if max_cycles is not None and cycles >= max_cycles:
                stop_reason = "MAX_CYCLES_REACHED"
                break
            if duration_seconds is not None and self.monotonic() - started >= duration_seconds:
                stop_reason = "DURATION_REACHED"
                break
            self.cycle()
            cycles += 1
            if cycle_interval_seconds:
                remaining = cycle_interval_seconds
                if duration_seconds is not None:
                    remaining = min(
                        remaining,
                        max(0.0, duration_seconds - (self.monotonic() - started)),
                    )
                if remaining:
                    self.sleep(remaining)
        self._last_stop_reason = stop_reason
        return self.final_report(clean_shutdown=True, stop_reason=stop_reason)

    def _source_after(self, *, cycle: int | None = None) -> dict[str, dict[str, Any]]:
        after = self._fingerprints()
        if self.config.require_source_immutability and after != self._source_before:
            if self._state is not None:
                self._warn(
                    self.state.cycle if cycle is None else cycle,
                    ProspectiveCaptureWarningCodeV1.SOURCE_MUTATED,
                    self.clock(), {"before": self._source_before, "after": after},
                )
            raise ValueError("SOURCE_MUTATED")
        return after

    def final_report(
        self, *, clean_shutdown: bool, stop_reason: str | None = None,
    ) -> dict[str, Any]:
        boundary = canonical_utc(self.clock())
        reason = stop_reason or self._last_stop_reason or (
            "GRACEFUL_STOP" if clean_shutdown else "PROCESS_FAILED"
        )
        after = self._source_after()
        sufficiency = self._sufficiency_report(boundary, full_audit=True)
        latest = (
            None if not self.paths.latest_dataset_reference.is_file()
            else json.loads(self.paths.latest_dataset_reference.read_text(encoding="utf-8"))
        )
        report = {
            "schema_version": PROSPECTIVE_CAPTURE_RUNTIME_SCHEMA_V1,
            "run_id": self.run_id, "code_head": self.config.code_head,
            "started_at_utc": self.started_at_utc,
            "finished_at_utc": boundary,
            "stats": self.state.stats(boundary_utc=boundary),
            "outcome_stats": self.outcomes.stats(),
            "latest_dataset": latest,
            "data_sufficiency": sufficiency,
            "warnings": list(self.state.warnings()),
            "source_fingerprints_before": self._source_before,
            "source_fingerprints_after": after,
            "sources_unchanged": after == self._source_before,
            "sources_opened_read_only": True,
            "decision_feedback_writes": 0,
            "stop_reason": reason,
            "clean_shutdown": bool(clean_shutdown),
            "shadow_only": True, "execution_enabled": False,
        }
        _atomic_json(self.paths.final_report, report)
        _atomic_json(self.paths.pid_metadata, {
            "schema_version": PROSPECTIVE_CAPTURE_RUNTIME_SCHEMA_V1,
            "run_id": self.run_id, "pid": os.getpid(),
            "started_at_utc": self.started_at_utc,
            "actual_stop_utc": boundary,
            "status": "STOPPED" if clean_shutdown else "FAILED",
            "exit_code": 0 if clean_shutdown else 1,
            "stop_reason": reason,
            "execution_enabled": False,
        })
        return report

    def _close_resources(self) -> None:
        for name in ("_state", "_outcomes", "_watch_evidence", "_evidence", "_ledger"):
            resource = getattr(self, name)
            if resource is not None:
                resource.close()
                setattr(self, name, None)

    def close(
        self, *, clean_shutdown: bool = True, verify_sources: bool = True,
    ) -> None:
        if self._closed:
            return
        try:
            if self._state is not None and verify_sources:
                self.final_report(
                    clean_shutdown=clean_shutdown,
                    stop_reason=self._last_stop_reason,
                )
        finally:
            self._close_resources()
            self._lock.release()
            self._closed = True


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="prospective-evidence-capture")
    parser.add_argument("--shadow", action="store_true", required=True)
    parser.add_argument("--execution-disabled", action="store_true", required=True)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--decision-root", type=Path, required=True)
    parser.add_argument("--fused-snapshots-db", type=Path, required=True)
    parser.add_argument("--code-head", required=True)
    bounds = parser.add_mutually_exclusive_group(required=True)
    bounds.add_argument("--duration", type=float)
    bounds.add_argument("--max-cycles", type=int)
    parser.add_argument("--cycle-interval", type=float, default=0.0)
    parser.add_argument("--max-scheduled-pending", type=int, default=10_000)
    parser.add_argument("--max-observations-per-cycle", type=int, default=100)
    parser.add_argument("--max-decisions-discovered-per-cycle", type=int, default=100)
    parser.add_argument("--horizon", type=int, action="append", dest="horizons")
    parser.add_argument(
        "--allow-source-growth", action="store_true",
        help="Explicitly allow externally appended ledger/fused sources in a live shadow run.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    arguments = _build_parser().parse_args(argv)
    if not arguments.shadow or not arguments.execution_disabled:
        raise ValueError("CLI requires --shadow --execution-disabled")
    defaults = ProspectiveCapturePolicyV1()
    policy = ProspectiveCapturePolicyV1(
        horizons_seconds=(
            defaults.horizons_seconds if arguments.horizons is None
            else tuple(sorted(set(arguments.horizons)))
        ),
        max_scheduled_pending=arguments.max_scheduled_pending,
        max_observations_per_cycle=arguments.max_observations_per_cycle,
        max_decisions_discovered_per_cycle=(
            arguments.max_decisions_discovered_per_cycle
        ),
    )
    config = ProspectiveCaptureConfigV1(
        arguments.decision_root, arguments.fused_snapshots_db,
        arguments.code_head, policy,
        require_source_immutability=not arguments.allow_source_growth,
    )
    capture = ProspectiveEvidenceCaptureV1(root=arguments.root, config=config)
    try:
        with capture:
            result = capture.run(
                duration_seconds=arguments.duration, max_cycles=arguments.max_cycles,
                cycle_interval_seconds=arguments.cycle_interval,
            )
    except BaseException:
        _atomic_json(capture.paths.pid_metadata, {
            "schema_version": PROSPECTIVE_CAPTURE_RUNTIME_SCHEMA_V1,
            "run_id": capture.run_id, "pid": os.getpid(),
            "started_at_utc": capture.started_at_utc,
            "actual_stop_utc": _utc_now(), "status": "FAILED",
            "exit_code": 1, "stop_reason": "PROCESS_FAILED",
            "execution_enabled": False,
        })
        raise
    print(json.dumps(result, sort_keys=True, indent=2, allow_nan=False))
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())


__all__ = [
    "DATA_SUFFICIENCY_REPORT_SCHEMA_V1", "EXECUTION_ENABLED",
    "PROSPECTIVE_CAPTURE_RUNTIME_SCHEMA_V1", "SHADOW_ONLY",
    "ProspectiveCaptureConfigV1", "ProspectiveCapturePathsV1",
    "ProspectiveEvidenceCaptureV1", "main", "validate_prospective_capture_root_v1",
]
