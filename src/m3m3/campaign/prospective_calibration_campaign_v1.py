"""Durable, shadow-only prospective calibration campaign orchestration.

This module composes the already-certified market, evidence, intake, decision,
outcome and calibration builders.  It deliberately owns no scoring, risk,
provider-normalisation or readiness thresholds.  The campaign contract is
immutable; operational progress is written to a separate lifecycle and to
append-only checkpoint artifacts.
"""
from __future__ import annotations

import argparse
from concurrent.futures import Future, ThreadPoolExecutor
from collections import Counter
from contextlib import ExitStack, closing, nullcontext
from contextvars import ContextVar
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
import hashlib
from heapq import nlargest
import json
from math import ceil
import os
from pathlib import Path, PurePosixPath, PureWindowsPath
from queue import Empty, Queue, SimpleQueue
import re
import shutil
import sqlite3
import stat
import subprocess
import sys
import tempfile
import threading
import time
import traceback
from typing import Any, Iterable, Mapping

import psutil

from m3m3.campaign.durable_decision_intake_bridge_v1 import (
    DurableDecisionIntakeBridgePathsV1, DurableDecisionIntakeBridgeV1,
)
from m3m3.campaign.admission_profile_bridge_v1 import (
    CONTRACT_KEY, frozen_admission_v1, observation_highwater_v1, snapshot_admission_v1,
)
from m3m3.campaign.admission_market_v1 import LEGACY_FIELDS, SEMANTICS
from m3m3.campaign import channel_bytes_v1 as counters
from m3m3.campaign import close_certification_v1 as certification
from m3m3.campaign import discard_sample_v1 as discard_sample
from m3m3.campaign import liquidity_diagnostics_v1 as diagnostics
from m3m3.campaign import market_originals_v1 as originals
from m3m3.campaign.reference_coverage_v1 import read_coverage_metrics
from m3m3.campaign.curve_supply_v1 import VALUATION_BASIS, supply_highwater
from m3m3.campaign.outcome_reference_v1 import OutcomeReferenceV1, readonly, sample_evidence
from m3m3.campaign.outcome_reference_v2 import (
    DEFAULT_REQUESTS_PER_HOUR, MAX_REQUESTS_PER_HOUR, OutcomeReferenceV2,
)
from m3m3.campaign.candidate_register_v1 import (
    CLOSE_ADMISSION_PAGES, REGISTER_ENV, REGISTER_FILENAME, REGISTER_INCOMPLETE,
    acquisition_market_facts, candidate_register_usable, close_report as candidate_register_report, enable_discard_sample,
    initialize_register, record as record_candidates, record_drop, record_mint_supplies,
    reserve_mint_supply_probe, sync_admission,
)
from m3m3.providers import ProviderError
from m3m3.providers.acquisition_limit import AcquisitionLimit
from m3m3.ingestion.gecko.shared_budget_v1 import BUDGET_ENV, GeckoSharedBudgetV1
from m3m3.campaign.admission_replay_v1 import (
    verify_admission_identity_v1, verify_admission_segment_v1, verify_admission_v1,
)
from m3m3.campaign.close_sqlite_integrity_v1 import run_close_integrity_v1, store_stamp
from m3m3.campaign.close_rolling_proof_v1 import open_proof, replay_seed_v1, seal_proof
from m3m3.campaign.evidence_provenance_comparison_v1 import compare_campaign_v1, write_comparison_report_v1
from m3m3.campaign.campaign_evidence_proof_v1 import (
    campaign_evidence_proof_v1, checkpoint_graph_v1, graph_artifacts_v1, sealed_evidence_heads_v1, verify_graph_heads_v1,
)
from m3m3.campaign.prospective_close_seal_v1 import (
    close_input_digest, process_disappeared, require_sqlite_header, require_stopped_process,
)
from m3m3.campaign.live_feature_evidence_acquisition_v1 import (
    IncrementalFusedCandidateLoaderV1,
    LiveFeatureEvidenceAcquirerV1,
)
from m3m3.campaign.prospective_evidence_capture_v1 import (
    ProspectiveCaptureConfigV1,
    ProspectiveCapturePathsV1,
    ProspectiveEvidenceCaptureV1,
)
from m3m3.campaign.shadow_decision_runtime_v1 import (
    DECISION_EVIDENCE_MANIFEST_SCHEMA_V1,
    ShadowDecisionReplaySnapshotV1,
    ShadowDecisionRuntimeConfigV1,
    ShadowDecisionRuntimeV1,
    _JsonRiskContextProviderV1,
    _JsonlTriggerSourceV1,
    freeze_close_signal_replay_v1,
    read_signal_replay_prefix_v1,
    replay_segment_content_v1,
    replay_shadow_decision_runtime_v1,
    snapshot_shadow_decision_runtime_for_replay_v1,
    snapshot_shadow_decision_segment_for_replay_v1,
    validate_signal_intake_frontier_v1,
    verify_sealed_signal_prefix_v1,
)
from m3m3.campaign.shadow_v1 import WORKER_MODULES, CampaignConfig, campaign_status, request_stop
from m3m3.decision.evidence_provenance_contract_v1 import (
    EVIDENCE_PROVENANCE_KEY, EVIDENCE_PROVENANCE_VERSION_V1, evidence_provenance_version_v1,
)
from m3m3.decision.intake_bridge_contract_v1 import (
    DurableDecisionIntakePolicyV1,
    DurableDecisionIntakeSourcePathsV1,
    ShadowRiskSeedV1,
)
from m3m3.decision.materializers.signal_materialization_v1 import (
    SignalMaterializationRepositoriesV1,
)
from m3m3.decision.prospective_evidence_contract_v1 import ProspectiveCapturePolicyV1
from m3m3.decision.shadow_decision_runtime_contract_v1 import (
    ShadowDecisionRuntimePolicyV1, validate_signal_validity_seconds_v1,
    validate_max_runtime_queued_triggers_v1,
)
from m3m3.campaign.capture_worker_v1 import CaptureWorkerFailedV1, CaptureWorkerTimeoutV1, CaptureWorkerV1
from m3m3.campaign.campaign_heartbeat_v1 import (
    HEARTBEAT_FILENAME, HEARTBEAT_SCHEMA_V1, REFERENCE_FAILURE_MARKER, REFERENCE_WORKER_FAILED,
    ORIGINALS_REJECTED, ORIGINALS_REJECTION_MARKER, RESTART_SCHEMA_V1, RESTARTS_FILENAME,
    append_restart_record_v1, gap_seconds_v1, read_heartbeat_v1, restart_summary_v1,
    written_by_another_process_v1,
)
from m3m3.campaign.cycle_profile_v1 import (
    CYCLE_PROFILE_FILENAME, NULL_PROFILER, CycleProfilerV1, DecisionTimingRecorderV1,
    max_bytes_from_environment, profiler_enabled_by_environment,
    provider_snapshot_v1, resource_sampler_v1,
)
from m3m3.decision.signal_contract_v1 import canonical_digest, canonical_utc, parse_utc
from m3m3.dev_reputation.memory_store_v1 import (
    DEVELOPER_MEMORY_SCHEMA_V1,
    RECORDED_IDENTITY_TYPES,
    DeveloperMemoryStoreV1,
)
from m3m3.events.feature_evidence_v1 import (
    CACHE_OBSERVATION_REUSED, LEGACY_HISTORY_REFERENCE, CandidateAcquisitionGateV1,
)
from m3m3.fusion.materializer_v1 import EVIDENCE_PROVENANCE_VERSION_ENV
from m3m3.ingestion.gmgn.evidence_provider_v1 import (
    GMGNEvidenceProviderV1, validate_gmgn_request_budget,
)
from m3m3.ingestion.solana.token_evidence_v1 import SolanaTokenEvidenceClientV1
from m3m3.market_watch.admitted_v1 import (
    AdmittedTokenWatchPolicyV1, AdmittedWatchProviderV1, COINGECKO_DEMO_BATCH_SIZE,
    COINGECKO_DEMO_CREDIT_LIMIT, COINGECKO_DEMO_PROVIDER,
)
from m3m3.market_watch.coingecko_v1 import CoinGeckoDemoPriceProviderV1, DEMO_API_KEY_ENV
from m3m3.storage.evidence_provenance_comparison_v1 import (
    COMPARISON_DIRECTORY_SUFFIX, COMPARISON_MINIMUM_FREE_DISK_ENV, DEFAULT_MINIMUM_FREE_DISK_BYTES,
    attempt_comparison_v1, comparison_enabled_v1, require_comparison_disk_reserve_v1,
)
from m3m3.storage.feature_evidence_v1 import FeatureEvidenceStoreV1, unresolved_pending_count_v1
from m3m3.storage.prospective_campaign_v1 import ProspectiveCampaignWriterGuardV1
from m3m3.storage.shadow_decision_ledger_v1 import ShadowDecisionLedgerReaderV1
from m3m3.storage.shadow_decision_runtime_state_v1 import (
    empty_runtime_queue_metrics_v1, read_runtime_blocking_failures_v1, read_runtime_queue_metrics_v1,
)
from m3m3.storage.signal_source_history_v1 import (
    SignalSourceHistoryReaderV1,
    SignalSourceHistoryStoreV1,
)
from m3m3.core.atomic_replace_v1 import read_text_with_retry, replace_with_retry


SCHEMA_VERSION = "m3m3-prospective-calibration-campaign/v1"
CHECKPOINT_SCHEMA = "m3m3-prospective-calibration-checkpoint/v1"
POLICY_VERSION = "m3m3-prospective-calibration-campaign-policy/v1"
STATES = frozenset({"STARTING", "RUNNING", "DEGRADED", "STOPPING", "CLOSED", "FAILED"})
CHAINS = ("solana", "robinhood")
SOLANA_ONLY = ("solana",)
HORIZONS = (300, 600, 1800, 3600)
_DEFAULT_CAPTURE_POLICY = ProspectiveCapturePolicyV1(horizons_seconds=HORIZONS)
MAX_CAPTURE_OBSERVATIONS_PER_CYCLE = 300
MIN_CAPTURE_SCHEDULED_PENDING = len(HORIZONS)
MAX_CAPTURE_SCHEDULED_PENDING = _DEFAULT_CAPTURE_POLICY.max_scheduled_pending
RUN_ID_PATTERN = __import__("re").compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
DEFAULT_DURATION_SECONDS = 30 * 24 * 60 * 60
# Two serial SQLite sweeps and the sealed-input verification grow with
# campaign size. Keep the 15-minute default and allow an explicit long-run budget.
MAX_FINALIZATION_TIMEOUT_SECONDS = 10800
DEFAULT_CYCLE_INTERVAL_SECONDS = 60.0
ACQUISITION_MAX_SECONDS = 20.0
GMGN_ACQUISITION_MIN_INTERVAL_SECONDS = 0.25
# Decision runtime policy of every campaign chain (also used by offline replay).
CAMPAIGN_RUNTIME_POLICY_V1 = ShadowDecisionRuntimePolicyV1(
    max_pending_global=1000, max_pending_per_token=25,
    max_retries=3, max_evaluations_per_cycle=100,
)
# Rolling replay re-executes each committed ledger segment at checkpoints so
# the close only replays the tail.  ~15 ms per decision: 5000 is ~75 s.
ROLLING_REPLAY_SEGMENT_LIMIT = 5000
# triggers.jsonl / risk-contexts.json / the intake report are compatibility
# exports of the bridge's SQLite state, and every in-campaign reader (decision
# runtime, replay) reads SQLite.  Rewriting them is linear in the rows exported
# (measured ~0.12 ms per row per cycle), so a long run would pay O(N) every
# cycle.  None = publish once at the first cycle and again at a clean close.
INTAKE_EXPORT_INTERVAL_SECONDS = None
# Capture worker bounds (module constants: not policy, not in the contract digest).
CAPTURE_WORKER_START_TIMEOUT_SECONDS = 300.0
CAPTURE_WORKER_HOLD_TIMEOUT_SECONDS = 300.0
CAPTURE_WORKER_SYNC_TIMEOUT_SECONDS = 300.0
CAPTURE_WORKER_STOP_TIMEOUT_SECONDS = 300.0
# Failure cleanup gives cooperative capture threads a short chance to exit.
# This is operational only and is intentionally outside the contract digest.
CAPTURE_WORKER_ABANDON_WAIT_SECONDS = 2.0
ROLLING_REPLAY_TIMEOUT_SECONDS = 600.0
# Leave time in the minute for the independently scheduled fusion worker
# and for capture workers to acknowledge RESUME after checkpointing.
LIVE_CHECKPOINT_CYCLE_SECONDS = 46.0
LIVE_CHECKPOINT_DRAIN_SECONDS = 10.0
LIVE_CHECKPOINT_RESUME_SECONDS = 2.0
_live_checkpoint_deadline: ContextVar[float | None] = ContextVar("live_checkpoint_deadline", default=None)
DEFAULT_CHECKPOINT_INTERVAL_SECONDS = 24 * 60 * 60
LIVE_EVIDENCE_MAX_AGE_SECONDS = 300
PIPELINE_CLOCK_CATCHUP_MAX_SECONDS = 900.0
FINAL_CLOCK_CATCHUP_MAX_SECONDS = 600.0
CLOCK_WAIT_POLL_SECONDS = 0.5
CLOSE_SUPERVISOR_EXIT_MAX_SECONDS = 120.0
CLOSE_INTENT_PROTOCOL = "m3m3-prospective-calibration-stop-seal/v1"
CLOSE_SEAL_SCHEMA = "m3m3-prospective-calibration-stop-seal/v2"
MAX_CLOSE_RETRIES = 3
FORBIDDEN_ENVIRONMENT_KEYS = (
    "GMGN_PRIVATE_KEY", "PRIVATE_KEY", "SIGNER_PRIVATE_KEY", "EXECUTION_PRIVATE_KEY",
)


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[3]


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _atomic_json(path: Path, value: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as stream:
            json.dump(value, stream, sort_keys=True, indent=2, allow_nan=False)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        if path.name == Path(certification.manifest.PUBLICATION).name:
            # _complete_publication owns the retry clock, including replace.
            os.replace(temporary, path)
        else:
            replace_with_retry(temporary, path)
    finally:
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass


def _journal_line(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n"


def _append_jsonl(path: Path, value: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8", newline="\n") as stream:
        stream.write(_journal_line(value))
        stream.flush()
        os.fsync(stream.fileno())


def _git_head() -> str:
    result = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=_repo_root(), check=True,
        capture_output=True, text=True, timeout=15,
    )
    value = result.stdout.strip().lower()
    if len(value) != 40 or any(character not in "0123456789abcdef" for character in value):
        raise ValueError("invalid Git HEAD")
    return value


def _validate_campaign_id(value: str) -> str:
    if not RUN_ID_PATTERN.fullmatch(str(value)) or "/" in value or "\\" in value:
        raise ValueError("invalid campaign_id")
    return str(value)


def _pid_alive(pid: Any) -> bool:
    try:
        return _same_process_running(psutil.Process(int(pid)))
    except (TypeError, ValueError, psutil.Error, OSError):
        return False


UNKNOWN = "UNKNOWN"
SQLITE_INTEGRITY_SLOW_SECONDS = 60.0


def _process_create_time(pid: Any) -> float | None:
    try:
        return psutil.Process(int(pid)).create_time()
    except (TypeError, ValueError, psutil.Error):
        return None


def _is_database_file(path: str) -> bool:
    return str(path).lower().endswith((".sqlite3", ".sqlite3-wal", ".sqlite3-shm"))


_WINDOWS_SYNCHRONIZE = 0x00100000
_WINDOWS_PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
_WINDOWS_ERROR_INVALID_PARAMETER = 87
_WINDOWS_WAIT_OBJECT_0 = 0
_WINDOWS_WAIT_TIMEOUT = 0x102


def _is_own_console_host_v1(child: psutil.Process, name: str) -> bool:
    """True only for the Windows console host attached to this manager's console.

    ``conhost.exe`` whose parent PID is the manager itself cannot outlive the
    manager, so it is not a leaked process.  Any other ``conhost.exe`` (other
    parent) and every process on non-Windows systems stays counted.  A failure
    of ``ppid()`` propagates to the caller, which reports UNKNOWN.
    """
    if os.name != "nt" or name.lower() != "conhost.exe":
        return False
    return child.ppid() == os.getpid()


def _child_has_exited_v1(child: psutil.Process) -> bool:
    """Return True when ``child`` has already exited, False when it is live.

    On Windows ``psutil.Process.wait`` waits on the process handle but then also
    polls ``pid_exists`` until its deadline, so ``wait(timeout=0)`` raises
    ``TimeoutExpired`` for an exited process whose PID is still enumerable (for
    example while any handle to it is open).  There the state is read from the
    process handle itself.  Other OSes keep ``wait(timeout=0)``.  Failures raise
    ``OSError`` so the caller reports UNKNOWN rather than "no orphans".
    """
    if os.name != "nt":
        try:
            child.wait(timeout=0)
            return True
        except psutil.TimeoutExpired:
            return False
    import ctypes
    from ctypes import wintypes

    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
    kernel32.OpenProcess.restype = wintypes.HANDLE
    kernel32.WaitForSingleObject.argtypes = [wintypes.HANDLE, wintypes.DWORD]
    kernel32.WaitForSingleObject.restype = wintypes.DWORD
    kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
    kernel32.CloseHandle.restype = wintypes.BOOL
    handle = kernel32.OpenProcess(
        _WINDOWS_SYNCHRONIZE | _WINDOWS_PROCESS_QUERY_LIMITED_INFORMATION,
        False, child.pid,
    )
    if not handle:
        error = ctypes.get_last_error()
        if error == _WINDOWS_ERROR_INVALID_PARAMETER:
            return True  # the PID no longer exists
        raise OSError(error, f"OpenProcess failed for pid {child.pid}")
    try:
        state = kernel32.WaitForSingleObject(handle, 0)
        if state == _WINDOWS_WAIT_OBJECT_0:
            return True
        if state == _WINDOWS_WAIT_TIMEOUT:
            return False
        raise OSError(
            ctypes.get_last_error(),
            f"WaitForSingleObject returned {state:#x} for pid {child.pid}",
        )
    finally:
        kernel32.CloseHandle(handle)


def _same_process_running(process: psutil.Process) -> bool:
    try:
        return (process.is_running() and not _child_has_exited_v1(process)
                and process.status() != psutil.STATUS_ZOMBIE
                and process.is_running())
    except psutil.Error as error:
        if not process_disappeared(error, process.pid):
            raise
        return False


def measure_manager_termination_v1(manager: Mapping[str, Any]) -> dict[str, Any]:
    """State whether the recorded manager process is gone, from its record.

    ``manager`` is ``process/manager.json``.  TERMINATED needs both the exit
    record the manager writes when ``run`` returns and proof that the recorded
    process (PID plus creation time, so PID reuse cannot fool it) no longer
    exists.  Anything else is RUNNING or UNKNOWN, never a guess.
    """
    pid = manager.get("pid")
    recorded_create_time = manager.get("process_create_time")
    exit_record = manager.get("exit")
    try:
        process = psutil.Process(int(pid))
        alive = process.is_running() and process.status() != psutil.STATUS_ZOMBIE
        if alive and recorded_create_time is not None:
            if abs(process.create_time() - float(recorded_create_time)) > 1.0:
                alive = False  # the PID now belongs to a different process
    except psutil.NoSuchProcess:
        alive = False
    except (TypeError, ValueError, psutil.Error) as error:
        # AccessDenied, a corrupt PID or create time: cannot tell, so say so.
        return {"status": UNKNOWN, "pid": pid, "reason": type(error).__name__}
    if alive:
        return {"status": "RUNNING", "pid": pid}
    if not isinstance(exit_record, Mapping):
        return {"status": UNKNOWN, "pid": pid, "reason": "NO_EXIT_RECORD"}
    return {"status": "TERMINATED", "pid": pid, "exit": dict(exit_record)}


def _read_json(path: Path) -> dict[str, Any]:
    value = json.loads(read_text_with_retry(path))
    if not isinstance(value, dict):
        raise ValueError(f"JSON object required:{path}")
    return value


class CampaignContractReadErrorV1(ValueError):
    """The frozen campaign contract could not be loaded."""


def _read_campaign_contract(path: Path) -> dict[str, Any]:
    from m3m3.dashboard.admission_profiles_v1 import unique_json_object

    value = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=unique_json_object)
    if not isinstance(value, dict):
        raise ValueError("CAMPAIGN_CONTRACT_OBJECT_REQUIRED")
    return value


def _readonly(path: Path, *, timeout: float = 30.0) -> sqlite3.Connection:
    remaining = _checkpoint_time_left()
    if remaining is not None:
        timeout = min(timeout, remaining, 0.1)
    connection = sqlite3.connect(f"file:{path.resolve().as_posix()}?mode=ro", uri=True, timeout=timeout)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA query_only=ON")
    deadline = _live_checkpoint_deadline.get()
    if deadline is not None:
        connection.set_progress_handler(lambda: time.monotonic() >= deadline, 1024)
    return connection


def _table_count(
    path: Path, table: str, where: str = "", params: tuple[Any, ...] = (), *, strict: bool = True,
) -> int:
    if not path.is_file():
        return 0
    try:
        with closing(_readonly(path)) as connection:
            row = connection.execute(f'SELECT COUNT(*) FROM "{table}" {where}', params).fetchone()
            return int(row[0])
    except sqlite3.Error:
        if strict:
            raise
        return 0


def _runtime_queue_metrics(
    path: Path, chain: str, limit: int, *, strict: bool = True, sealed: bool = False,
) -> dict[str, int]:
    connection = (
        sqlite3.connect(path.resolve().as_uri() + "?mode=ro&immutable=1", uri=True)
        if sealed else _readonly(path)
    )
    with closing(connection):
        counts = read_runtime_queue_metrics_v1(connection, limit)
    if counts.keys() - {chain}:
        raise sqlite3.DatabaseError("unexpected chain in campaign runtime queue")
    return counts.get(chain, empty_runtime_queue_metrics_v1(limit))


def runtime_queue_readiness_blocker_v1(metrics: Mapping[str, Any] | str) -> str | None:
    rejected = metrics.get("not_admitted_load") if isinstance(metrics, Mapping) else None
    if type(rejected) is not int or rejected < 0:
        return "RUNTIME_LOAD_REJECTIONS_UNMEASURABLE"
    return "RUNTIME_LOAD_REJECTIONS_PRESENT" if rejected else None


def _runtime_blocking_work(path: Path, *, strict: bool = True) -> dict[str, Any]:
    with closing(_readonly(path)) as db:
        db.execute("BEGIN")
        return {
            "failed_by_code": read_runtime_blocking_failures_v1(db),
            "ledger_pending": db.execute(
                "SELECT COUNT(*) FROM shadow_decision_runtime_item_v1 WHERE state='LEDGER_PENDING'",
            ).fetchone()[0],
        }


def _directory_bytes(
    path: Path, *, skip: Path | None = None, stores: set[str] | None = None,
) -> int:
    total = 0
    for directory, subdirs, files in os.walk(path):
        _checkpoint_time_left()
        subdirs[:] = [name for name in subdirs if not name.endswith(COMPARISON_DIRECTORY_SUFFIX)]
        if skip is not None and Path(directory) == skip.parent and skip.name in subdirs:
            subdirs.remove(skip.name)
        for name in files:
            # Observation-only profiling must not affect disk guards.
            if (name.startswith((CYCLE_PROFILE_FILENAME, ".provenance-comparison.json."))
                    or name in {"archive_index.json.writer.lock", "provenance-comparison.json"}):
                continue
            item = Path(directory) / name
            try:
                total += item.stat().st_size
            except OSError:
                # Atomic writers can rename a file while it is being counted.
                continue
            if stores is not None and _store_identity(item.suffix) == ".sqlite3":
                try:
                    item = item.resolve()
                except (OSError, RuntimeError):
                    pass
                stores.add(item.as_posix())
    return total


@dataclass(frozen=True)
class CampaignPathsV1:
    campaign_id: str
    repository_root: Path

    @classmethod
    def create(cls, campaign_id: str, repository_root: str | Path | None = None) -> "CampaignPathsV1":
        return cls(_validate_campaign_id(campaign_id), Path(repository_root or _repo_root()).resolve())

    @property
    def root(self) -> Path:
        return self.repository_root / "data/shadow/calibration_campaign/v1" / self.campaign_id

    @property
    def contract(self) -> Path:
        return self.root / "contract.json"

    @property
    def classification(self) -> Path:
        # Optional operator verdict (e.g. INVALID/ABORTED) written after review.
        return self.root / "classification.json"

    @property
    def lifecycle(self) -> Path:
        return self.root / "lifecycle.json"

    @property
    def state_log(self) -> Path:
        return self.root / "lifecycle.jsonl"

    @property
    def manager_pid(self) -> Path:
        return self.root / "process/manager.json"

    @property
    def writer_lock(self) -> Path:
        return self.root / "process/campaign-state.json"

    @property
    def stop_request(self) -> Path:
        return self.root / "control/stop.request.json"

    @property
    def checkpoint_request(self) -> Path:
        return self.root / "control/checkpoint.request.json"

    @property
    def checkpoint_latest(self) -> Path:
        return self.root / "checkpoints/latest.json"

    @property
    def checkpoint_dir(self) -> Path:
        return self.root / "checkpoints/history"

    @property
    def checkpoint_index(self) -> Path:
        return self.checkpoint_latest.with_name("archive_index.json")

    @property
    def finalization(self) -> Path:
        return self.root / "reports/finalization.json"

    @property
    def stop_seal(self) -> Path:
        return self.root / "reports/stop-seal.json"

    @property
    def admitted_watch_report(self) -> Path:
        return self.root / "reports/admitted-token-watch.json"

    @property
    def market_root(self) -> Path:
        return self.repository_root / "data/shadow/v6_8_3b" / self.campaign_id

    @property
    def market_db(self) -> Path:
        return self.market_root / "shadow.sqlite3"

    @property
    def feature_root(self) -> Path:
        return self.repository_root / "data/shadow/feature_evidence/v6_8_13" / self.campaign_id

    @property
    def developer_memory_db(self) -> Path:
        # Inside feature_root, so final cleanup checkpoints and audits it.
        return self.feature_root / "developer-memory.sqlite3"

    def chain_run_id(self, chain: str) -> str:
        return self.campaign_id if chain == "solana" else f"{self.campaign_id}-{chain}"

    def intake_root(self, chain: str) -> Path:
        return self.repository_root / "data/shadow/decision_inputs/v6_8_1a" / self.chain_run_id(chain)

    def runtime_root(self, chain: str) -> Path:
        return self.repository_root / "data/shadow/decision_runtime/v6_8_1" / self.chain_run_id(chain)

    def prospective_root(self, chain: str) -> Path:
        return self.repository_root / "data/shadow/prospective_evidence/v6_8_3a" / self.chain_run_id(chain)

    @property
    def readiness_root(self) -> Path:
        return self.repository_root / "data/shadow/calibration_readiness/v6_8_13" / self.campaign_id

    @property
    def replay_root(self) -> Path:
        return self.root / "replay"

    @property
    def chains(self) -> tuple[str, ...]:
        try:
            contract = _read_campaign_contract(self.contract)
        except FileNotFoundError:
            # Runs without a frozen contract (pre-contract shadow runs, read-only
            # dashboard fixtures) keep the historical two-chain scope. A contract
            # that exists but cannot be read still fails closed below.
            return CHAINS
        except (OSError, ValueError, RecursionError) as error:
            raise CampaignContractReadErrorV1(f"CAMPAIGN_CONTRACT_UNREADABLE:{self.contract}") from error
        return _contract_chains(contract)

    def data_roots(self) -> tuple[Path, ...]:
        chains = self.chains
        return (
            self.market_root,
            self.feature_root,
            *(self.intake_root(chain) for chain in chains),
            *(self.runtime_root(chain) for chain in chains),
            *(self.prospective_root(chain) for chain in chains),
        )


@dataclass(frozen=True)
class CampaignPolicyV1:
    duration_seconds: float = DEFAULT_DURATION_SECONDS
    cycle_interval_seconds: float = DEFAULT_CYCLE_INTERVAL_SECONDS
    checkpoint_interval_seconds: float = DEFAULT_CHECKPOINT_INTERVAL_SECONDS
    max_candidates_per_cycle: int = 8
    max_evidence_age_seconds: int = 172800
    max_concurrency: int = 2
    rpc_max_requests_per_minute: int = 12
    gmgn_max_requests_per_minute: int = 6
    max_disk_bytes: int = 150 * 1024 * 1024 * 1024
    minimum_free_disk_bytes: int = DEFAULT_MINIMUM_FREE_DISK_BYTES
    # Each in-campaign calibration dataset build is a full copy of every row
    # (~270 MB and ~100 s per chain for a 1h smoke, linear in run length), and
    # the forced build at close took ~200 of the 204 s drain.  Readiness
    # reassessment v2 builds its own dataset at review time, so campaigns do
    # not build by default; the interval applies only when builds are enabled.
    in_campaign_dataset_builds: bool = False
    dataset_build_interval_seconds: float = 21600.0
    # This is the full close-path budget, not a replay timeout.  The validated
    # endurance path contains a bounded drain, a final outcome/checkpoint
    # reconciliation, snapshot freeze, replay, cleanup and final reporting.
    # 600 seconds was structurally smaller than the measured mandatory path
    # (615.457 seconds before cleanup); 900 seconds preserves a hard bound and
    # leaves a measured cleanup/report reserve without changing replay's own
    # 300 second limit.
    finalization_timeout_seconds: float = 900.0
    replay_timeout_seconds: float = 300.0
    replay_no_progress_seconds: float = 60.0
    close_integrity_workers: int = field(default=1, kw_only=True)
    close_reuse_rolling_proofs: bool = field(default=False, kw_only=True)
    gmgn_mode: str = "auto"
    policy_version: str = POLICY_VERSION
    max_observations_per_cycle: int = _DEFAULT_CAPTURE_POLICY.max_observations_per_cycle
    max_scheduled_pending: int = _DEFAULT_CAPTURE_POLICY.max_scheduled_pending
    signal_validity_seconds: int | None = None
    max_runtime_queued_triggers: int | None = None
    admitted_token_watch: AdmittedTokenWatchPolicyV1 | None = field(default=None, kw_only=True)
    reference_requests_per_minute: int | None = field(default=None, kw_only=True)
    reference_scheduler: str = field(default="v1", kw_only=True)
    reference_requests_per_hour: int | None = field(default=None, kw_only=True)
    capture_market_originals: bool = field(default=False, kw_only=True)
    market_originals_version: str = field(default=originals.VERSION, kw_only=True)
    liquidity_loss_verification: bool = field(default=False, kw_only=True)
    prioritize_reference_liquidity: bool = field(default=False, kw_only=True)
    bounded_live_checkpoints: bool = field(default=False, kw_only=True)
    close_certification: bool = field(default=False, kw_only=True)
    liquidity_adjudication: bool = field(default=False, kw_only=True)
    candidate_register: bool = field(default=False, kw_only=True)
    curve_supply_valuation: bool = field(default=False, kw_only=True)
    discard_sample_requests_per_hour: int | None = field(default=None, kw_only=True)
    discard_sample_expanded: bool = field(default=False, kw_only=True)
    chains: tuple[str, ...] = field(default=CHAINS, kw_only=True)
    _capture_limits_explicit: bool = field(default=False, repr=False, compare=False, kw_only=True)

    def __post_init__(self) -> None:
        if type(self.close_integrity_workers) is not int or self.close_integrity_workers not in (1, 2, 4):
            raise ValueError("close integrity worker count must be 1, 2 or 4")
        if type(self.close_reuse_rolling_proofs) is not bool:
            raise ValueError("close rolling proof reuse must be boolean")
        if self.chains not in (CHAINS, SOLANA_ONLY):
            raise ValueError("INVALID_CAMPAIGN_CHAIN_SCOPE")
        if self.reference_scheduler == "v2":
            if self.reference_requests_per_minute is not None:
                raise ValueError("reference scheduler v2 requires an hourly budget")
            if self.reference_requests_per_hour is None:
                object.__setattr__(self, "reference_requests_per_hour", DEFAULT_REQUESTS_PER_HOUR)
            if (type(self.reference_requests_per_hour) is not int
                    or not 1 <= self.reference_requests_per_hour <= MAX_REQUESTS_PER_HOUR):
                raise ValueError(f"reference price request budget must be 1..{MAX_REQUESTS_PER_HOUR} per hour")
        elif self.reference_scheduler != "v1" or self.reference_requests_per_hour is not None:
            raise ValueError("the hourly reference budget requires scheduler v2")
        if self.market_originals_version not in (originals.VERSION, originals.LEGACY_VERSION):
            raise ValueError("INVALID_MARKET_ORIGINALS_VERSION")
        if type(self.capture_market_originals) is not bool or (
            self.capture_market_originals and self.reference_scheduler != "v2"
        ):
            raise ValueError("market originals require reference scheduler v2")
        if type(self.liquidity_loss_verification) is not bool or (
            self.liquidity_loss_verification and self.reference_scheduler != "v2"
        ):
            raise ValueError("liquidity loss verification requires reference scheduler v2")
        if type(self.liquidity_adjudication) is not bool or (
            self.liquidity_adjudication and not self.liquidity_loss_verification
        ):
            raise ValueError("liquidity adjudication requires liquidity loss verification")
        if type(self.prioritize_reference_liquidity) is not bool or (
            self.prioritize_reference_liquidity and not self.liquidity_loss_verification
        ):
            raise ValueError("prioritized reference liquidity requires liquidity loss verification")
        if type(self.close_certification) is not bool or self.close_certification and (
            self.reference_scheduler != "v2" or self.discard_sample_requests_per_hour is None
        ):
            raise ValueError("close certification requires discard sampling and reference scheduler v2")
        if type(self.bounded_live_checkpoints) is not bool:
            raise ValueError("bounded live checkpoints must be a boolean")
        if type(self.candidate_register) is not bool:
            raise ValueError("candidate register must be boolean")
        if type(self.curve_supply_valuation) is not bool or self.curve_supply_valuation and not self.candidate_register:
            raise ValueError("curve supply valuation requires the candidate register")
        if self.discard_sample_requests_per_hour is not None and (
            type(self.discard_sample_requests_per_hour) is not int
            or not 0 <= self.discard_sample_requests_per_hour <= 60
            or not self.candidate_register or not self.reference_enabled
        ):
            raise ValueError("discard sampling requires the candidate register, reference outcomes and a budget of 0..60 per hour")
        if type(self.discard_sample_expanded) is not bool or self.discard_sample_expanded and (
            self.reference_scheduler != "v2" or self.discard_sample_requests_per_hour is None
            or self.reference_requests_per_hour > 120
        ):
            raise ValueError("expanded discard sampling requires scheduler v2, discard sampling and at most 120 reference requests per hour")
        if self.reference_requests_per_minute is not None and (
            type(self.reference_requests_per_minute) is not int or not 1 <= self.reference_requests_per_minute <= 5
        ):
            raise ValueError("reference price request budget must be 1..5 per minute")
        if self.admitted_token_watch is not None:
            if not isinstance(self.admitted_token_watch, AdmittedTokenWatchPolicyV1):
                raise ValueError("validated admitted token watch policy required")
            if self.in_campaign_dataset_builds:
                raise ValueError("fixture watch evidence is excluded from calibration builds")
        validate_signal_validity_seconds_v1(self.signal_validity_seconds)
        validate_max_runtime_queued_triggers_v1(self.max_runtime_queued_triggers)
        if not 1 <= self.duration_seconds <= DEFAULT_DURATION_SECONDS:
            raise ValueError("campaign duration must be between one second and 30 days")
        if not 0.1 <= self.cycle_interval_seconds <= 3600:
            raise ValueError("cycle interval outside bounded range")
        if not 1 <= self.checkpoint_interval_seconds <= DEFAULT_CHECKPOINT_INTERVAL_SECONDS:
            raise ValueError("checkpoint interval outside bounded range")
        if not 30 <= self.finalization_timeout_seconds <= MAX_FINALIZATION_TIMEOUT_SECONDS:
            raise ValueError("finalization timeout outside bounded range")
        if not 10 <= self.replay_timeout_seconds <= 1800:
            raise ValueError("replay timeout outside bounded range")
        if not 5 <= self.replay_no_progress_seconds <= self.replay_timeout_seconds:
            raise ValueError("replay no-progress timeout outside replay budget")
        if type(self.in_campaign_dataset_builds) is not bool:
            raise ValueError("in_campaign_dataset_builds must be boolean")
        if not 60 <= self.dataset_build_interval_seconds <= DEFAULT_DURATION_SECONDS:
            raise ValueError("dataset build interval outside bounded range")
        if not 1 <= self.max_candidates_per_cycle <= 64:
            raise ValueError("candidate limit outside bounded range")
        if not 1 <= self.max_concurrency <= 8:
            raise ValueError("concurrency outside bounded range")
        if self.gmgn_mode not in {"auto", "enabled", "disabled"}:
            raise ValueError("invalid GMGN mode")
        validate_gmgn_request_budget(self.gmgn_max_requests_per_minute)
        for name, minimum, maximum in (
            ("max_observations_per_cycle", 1, MAX_CAPTURE_OBSERVATIONS_PER_CYCLE),
            ("max_scheduled_pending", MIN_CAPTURE_SCHEDULED_PENDING, MAX_CAPTURE_SCHEDULED_PENDING),
        ):
            value = getattr(self, name)
            if type(value) is not int or not minimum <= value <= maximum:
                raise ValueError(f"{name} must be a whole number between {minimum} and {maximum}")

    @property
    def reference_enabled(self) -> bool:
        return self.reference_scheduler == "v2" or self.reference_requests_per_minute is not None

    @property
    def verified_dispositions_enabled(self) -> bool:
        return self.signal_validity_seconds is not None or self.max_runtime_queued_triggers is not None

    @property
    def capture_policy(self) -> ProspectiveCapturePolicyV1:
        return replace(
            _DEFAULT_CAPTURE_POLICY,
            max_observations_per_cycle=self.max_observations_per_cycle,
            max_scheduled_pending=self.max_scheduled_pending,
        )

    def to_dict(self) -> dict[str, Any]:
        values = dict(self.__dict__)
        del values["_capture_limits_explicit"]
        if self.close_integrity_workers == 1:
            del values["close_integrity_workers"]
        if not self.close_reuse_rolling_proofs:
            del values["close_reuse_rolling_proofs"]
        if self.chains == CHAINS:
            del values["chains"]
        else:
            values["chains"] = list(self.chains)
        if self.admitted_token_watch is None:
            del values["admitted_token_watch"]
        else:
            values["admitted_token_watch"] = self.admitted_token_watch.to_dict()
        for name in ("signal_validity_seconds", "max_runtime_queued_triggers", "reference_requests_per_minute",
                     "discard_sample_requests_per_hour"):
            if values[name] is None:
                del values[name]
        if not self._capture_limits_explicit and (
            self.max_observations_per_cycle == _DEFAULT_CAPTURE_POLICY.max_observations_per_cycle
            and self.max_scheduled_pending == _DEFAULT_CAPTURE_POLICY.max_scheduled_pending
        ):
            # The implicit pair has the same serialized policy and digest as C1.
            del values["max_observations_per_cycle"], values["max_scheduled_pending"]
        if not self.candidate_register:
            del values["candidate_register"]
        if not self.curve_supply_valuation:
            del values["curve_supply_valuation"]
        if not self.discard_sample_expanded:
            del values["discard_sample_expanded"]
        if not values.pop("capture_market_originals"):
            del values["market_originals_version"]
        elif self.market_originals_version == originals.VERSION:
            values["reference_store_max_bytes"] = originals.STORE_MAX_BYTES
        if not self.liquidity_loss_verification:
            del values["liquidity_loss_verification"]
        if not self.liquidity_adjudication:
            del values["liquidity_adjudication"]
        else:
            values[diagnostics.FROZEN_KEY] = diagnostics.FOLLOW_UP_SECONDS
        if not self.prioritize_reference_liquidity:
            del values["prioritize_reference_liquidity"]
        if not self.close_certification:
            del values["close_certification"]
        if not self.bounded_live_checkpoints:
            del values["bounded_live_checkpoints"]
        if self.reference_scheduler == "v1":
            del values["reference_scheduler"], values["reference_requests_per_hour"]
        return values

    @property
    def policy_digest(self) -> str:
        return canonical_digest(self.to_dict())


def _campaign_runtime_policy(policy):
    return replace(
        CAMPAIGN_RUNTIME_POLICY_V1,
        signal_validity_seconds=policy.signal_validity_seconds,
        max_runtime_queued_triggers=policy.max_runtime_queued_triggers,
    )


def _evidence_protocol(policy):
    runtime = ShadowDecisionRuntimeConfigV1(
        SignalMaterializationRepositoriesV1(), lambda _: None,
        runtime_policy=_campaign_runtime_policy(policy), strict_evidence=True,
    )
    return {
        "encoding_and_reducer_version": EVIDENCE_PROVENANCE_VERSION_V1,
        "decision_manifest_schema": DECISION_EVIDENCE_MANIFEST_SCHEMA_V1,
        "runtime_policy_fingerprint": runtime.policy_fingerprint,
    }


def campaign_contract_v1(
    paths: CampaignPathsV1, policy: CampaignPolicyV1, *, created_at_utc: str, code_head: str,
    admission_profiles: dict[str, Any] | None = None,
    evidence_provenance_version: str | None = None,
    _restore_frozen_admission: bool = False,
    _legacy_discard_sample_contract: bool = False,
) -> dict[str, Any]:
    created = canonical_utc(created_at_utc)
    deadline = (parse_utc(created) + timedelta(seconds=policy.duration_seconds)).isoformat(
        timespec="microseconds"
    ).replace("+00:00", "Z")
    value: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "campaign_id": paths.campaign_id,
        "created_at_utc": created,
        "deadline_utc": deadline,
        "planned_duration_seconds": policy.duration_seconds,
        "code_head": code_head,
        "policy": policy.to_dict(),
        "policy_digest": policy.policy_digest,
        "chains": list(policy.chains),
        "outcome_horizons_seconds": list(HORIZONS),
        "roots": {
            "campaign": str(paths.root),
            "market": str(paths.market_root),
            "feature_evidence": str(paths.feature_root),
            "readiness": str(paths.readiness_root),
            "intake": {chain: str(paths.intake_root(chain)) for chain in policy.chains},
            "decision_runtime": {chain: str(paths.runtime_root(chain)) for chain in policy.chains},
            "prospective_evidence": {chain: str(paths.prospective_root(chain)) for chain in policy.chains},
            "developer_memory": str(paths.developer_memory_db),
        },
        "developer_memory": {
            "schema_version": DEVELOPER_MEMORY_SCHEMA_V1,
            "scope": "per-campaign",
            "starts_empty": True,
            "historical_import": False,
            "writer": "campaign-manager-main-thread",
            "recorded_identity_types": sorted(RECORDED_IDENTITY_TYPES),
            "outcome_labels": "NOT_PRODUCED",
        },
        "safety": {
            "shadow_only": True,
            "execution_enabled": False,
            "signer_present": False,
            "private_key_present": False,
            "swap_enabled": False,
            "orders_enabled": False,
            "live_money_possible": False,
            "gmgn_read_only_only": True,
        },
        "temporal_rules": {
            "feature_timestamp_lte_evaluated_at": True,
            "outcome_timestamp_gte_evaluated_at_plus_horizon": True,
            "late_evidence_rewrites_history": False,
            "unsafe_reason_codes": ["POST_T_UNSAFE", "NOT_SAFE_FOR_DECISION_AT_T"],
        },
        "corpus_names": ["historical", "prospective-v1", "combined-eligible"],
        "commands": {
            name: f"python -m m3m3.campaign.prospective_calibration_campaign_v1 {name} --campaign-id {paths.campaign_id}"
            for name in ("status", "checkpoint", "stop", "resume")
        },
    }
    if (policy.admitted_token_watch is not None and policy.admitted_token_watch.provider == COINGECKO_DEMO_PROVIDER
            and set(admission_profiles or {}) != set(policy.chains)):
        raise ValueError(_watch_profile_error(policy))
    _require_profiles_in_scope(policy, admission_profiles or {})
    frozen = {}
    if admission_profiles is not None:
        frozen = frozen_admission_v1(admission_profiles, legacy_contract=_restore_frozen_admission)
        value[CONTRACT_KEY] = admission_profiles
    if policy.close_certification and (not evidence_provenance_version or "solana" not in frozen):
        raise ValueError("close certification requires evidence provenance and a Solana admission profile")
    _require_curve_supply_profile(policy, frozen)
    if policy.discard_sample_requests_per_hour is not None and not _legacy_discard_sample_contract:
        version = discard_sample.EXPANDED_VERSION if policy.discard_sample_expanded else discard_sample.VERSION
        value[discard_sample.CONTRACT_KEY] = discard_sample.contract_policy(version)
    if evidence_provenance_version is not None:
        value[EVIDENCE_PROVENANCE_KEY] = evidence_provenance_version
        evidence_provenance_version_v1(value)
        value["evidence_provenance_protocol"] = _evidence_protocol(policy)
    value["contract_digest"] = canonical_digest(value)
    return value


def _write_contract_once(paths: CampaignPathsV1, contract: Mapping[str, Any]) -> None:
    if paths.contract.is_file():
        if _read_campaign_contract(paths.contract) != dict(contract):
            raise ValueError("IMMUTABLE_CAMPAIGN_CONTRACT_MISMATCH")
        return
    _atomic_json(paths.contract, dict(contract))


def _watch_profile_error(policy: CampaignPolicyV1) -> str:
    if policy.chains == CHAINS:
        return "COINGECKO_WATCH_REQUIRES_ADMISSION_PROFILES_FOR_BOTH_CHAINS"
    return "COINGECKO_WATCH_REQUIRES_SOLANA_ADMISSION_PROFILE"


def _require_profiles_in_scope(policy: CampaignPolicyV1, profiles: Mapping[str, Any]) -> None:
    if profiles.keys() - set(policy.chains):
        raise ValueError("ADMISSION_PROFILE_OUTSIDE_CAMPAIGN_CHAIN_SCOPE")


def _require_curve_supply_profile(policy, profiles):
    solana = profiles.get("solana")
    if policy.curve_supply_valuation and (solana is None or solana.launch_curve_policy != "include"):
        raise ValueError("CURVE_SUPPLY_REQUIRES_SOLANA_CURVE_ADMISSION")


def _campaign_admission(paths, contract, policy, *, relocated=False):
    if CONTRACT_KEY not in contract:
        _require_curve_supply_profile(policy, {})
        return {}
    records = contract[CONTRACT_KEY]
    expected = campaign_contract_v1(
        paths, policy, created_at_utc=contract["created_at_utc"], code_head=contract["code_head"],
        admission_profiles=records,
        evidence_provenance_version=evidence_provenance_version_v1(contract),
        _restore_frozen_admission=True,
        _legacy_discard_sample_contract=discard_sample.CONTRACT_KEY not in contract,
    )
    if "chains" not in contract:
        del expected["chains"], expected["contract_digest"]
        expected["contract_digest"] = canonical_digest(expected)
    if relocated:
        original = contract["roots"]["campaign"]
        recorded_path_type = PureWindowsPath if PureWindowsPath(original).drive else PurePosixPath
        recorded_base = recorded_path_type(original).parents[4]

        def recorded_path(value):
            if isinstance(value, dict):
                return {key: recorded_path(path) for key, path in value.items()}
            return str(recorded_base.joinpath(*Path(value).relative_to(paths.repository_root).parts))

        expected["roots"] = recorded_path(expected["roots"])
        del expected["contract_digest"]
        expected["contract_digest"] = canonical_digest(expected)
    if expected != contract:
        raise ValueError("INVALID_ADMISSION_CAMPAIGN_CONTRACT")
    return frozen_admission_v1(records, legacy_contract=True)


def _verify_intake_admission_identity(paths, admission_profiles):
    for chain in paths.chains:
        bridge_db = paths.intake_root(chain) / "bridge-state.sqlite3"
        if chain in admission_profiles and not bridge_db.is_file() and paths.runtime_root(chain).exists():
            raise ValueError("ADMISSION_PROFILE_STATE_MISSING")
        verify_admission_identity_v1(bridge_db, admission_profiles.get(chain))


def _contract_chains(contract: Mapping[str, Any]) -> tuple[str, ...]:
    policy = contract.get("policy", {})
    chains = CHAINS
    if "chains" in policy:
        if policy["chains"] != list(SOLANA_ONLY):
            raise ValueError("INVALID_CAMPAIGN_CHAIN_SCOPE")
        chains = SOLANA_ONLY
    if contract.get("chains", list(CHAINS)) != list(chains):
        raise ValueError("CAMPAIGN_CHAIN_SCOPE_MISMATCH")
    return chains


def _policy_from_contract(contract: Mapping[str, Any]) -> CampaignPolicyV1:
    if contract.get("contract_digest") != canonical_digest({
        key: value for key, value in contract.items() if key != "contract_digest"
    }):
        raise ValueError("CAMPAIGN_CONTRACT_DIGEST_MISMATCH")
    strict_evidence = evidence_provenance_version_v1(contract) is not None
    if CONTRACT_KEY in contract:
        frozen_admission_v1(contract[CONTRACT_KEY], legacy_contract=True)
        if contract.get("schema_version") != SCHEMA_VERSION:
            raise ValueError("INVALID_ADMISSION_CAMPAIGN_SCOPE")
    policy = contract["policy"]
    if contract.get("policy_digest") != canonical_digest(policy):
        raise ValueError("CAMPAIGN_POLICY_DIGEST_MISMATCH")
    for name in ("signal_validity_seconds", "max_runtime_queued_triggers", "admitted_token_watch",
                 "reference_requests_per_minute", "discard_sample_requests_per_hour", "reference_requests_per_hour"):
        if name in policy and policy[name] is None:
            raise ValueError(f"{name} must be omitted when disabled")
    if "reference_scheduler" in policy and (policy["reference_scheduler"] != "v2"
                                            or "reference_requests_per_hour" not in policy):
        raise ValueError("INVALID_REFERENCE_SCHEDULER_CONTRACT")
    # Validate the serialized digest above before filling any legacy defaults.
    values = {**policy, "chains": _contract_chains(contract)}
    if "capture_market_originals" in policy:
        raise ValueError("UNVERSIONED_MARKET_ORIGINALS_CONTRACT")
    if "market_originals_version" in policy:
        if policy["market_originals_version"] not in (originals.VERSION, originals.LEGACY_VERSION):
            raise ValueError("INVALID_MARKET_ORIGINALS_VERSION")
        values["capture_market_originals"] = True
    if policy.get("market_originals_version") == originals.VERSION:
        limit = values.pop("reference_store_max_bytes", None)
        if type(limit) is not int or limit != originals.STORE_MAX_BYTES:
            raise ValueError("INVALID_REFERENCE_STORE_CAP")
    elif "reference_store_max_bytes" in policy:
        raise ValueError("INVALID_REFERENCE_STORE_CAP")
    if policy.get("liquidity_adjudication"):
        if not diagnostics.frozen(policy):
            raise ValueError("LIQUIDITY_FOLLOW_UP_CONTRACT_MISMATCH")
        del values[diagnostics.FROZEN_KEY]
    if "admitted_token_watch" in values:
        frozen_watch = values["admitted_token_watch"]
        watch = AdmittedTokenWatchPolicyV1(**frozen_watch)
        if watch.to_dict() != frozen_watch:
            raise ValueError("incomplete admitted token watch contract")
        values["admitted_token_watch"] = watch
    result = CampaignPolicyV1(
        **values,
        _capture_limits_explicit="max_observations_per_cycle" in policy or "max_scheduled_pending" in policy,
    )
    if result.close_certification and (not strict_evidence or "solana" not in contract.get(CONTRACT_KEY, {})):
        raise ValueError("CLOSE_CERTIFICATION_PROVENANCE_REQUIRED")
    sample_version = discard_sample.EXPANDED_VERSION if result.discard_sample_expanded else discard_sample.VERSION
    if (result.discard_sample_expanded or discard_sample.CONTRACT_KEY in contract) and (
        result.discard_sample_requests_per_hour is None
        or contract.get(discard_sample.CONTRACT_KEY) != discard_sample.contract_policy(sample_version)
    ):
        raise ValueError("DISCARD_SAMPLE_CONTRACT_POLICY_MISMATCH")
    _require_profiles_in_scope(result, contract.get(CONTRACT_KEY, {}))
    if strict_evidence and contract.get("evidence_provenance_protocol") != _evidence_protocol(result):
        raise ValueError("EVIDENCE_PROVENANCE_PROTOCOL_MISMATCH")
    return result


def _transition(paths: CampaignPathsV1, state: str, **changes: Any) -> dict[str, Any]:
    if state not in STATES:
        raise ValueError("invalid campaign state")
    previous = _read_json(paths.lifecycle) if paths.lifecycle.is_file() else {}
    sequence = int(previous.get("sequence", 0)) + 1
    now = canonical_utc(changes.pop("updated_at_utc", utc_now()))
    value = {
        "schema_version": SCHEMA_VERSION,
        "campaign_id": paths.campaign_id,
        "sequence": sequence,
        "state": state,
        "updated_at_utc": now,
        "manager_pid": changes.pop("manager_pid", previous.get("manager_pid")),
        "last_durable_evidence_at_utc": changes.pop(
            "last_durable_evidence_at_utc", previous.get("last_durable_evidence_at_utc")
        ),
        "last_checkpoint_id": changes.pop("last_checkpoint_id", previous.get("last_checkpoint_id")),
        "reason_codes": sorted(set(changes.pop("reason_codes", previous.get("reason_codes", [])))),
        "error": changes.pop("error", None),
        **changes,
    }
    if state == "CLOSED" and value.get("certification_verdict") == "PASS":
        _atomic_json(paths.root / certification.manifest.INTENT,
                     certification.manifest.intent(paths.root, value, _journal_line(value)))
    _atomic_json(paths.lifecycle, value)
    _append_jsonl(paths.state_log, value)
    return value


FINALIZATION_PHASES = frozenset({
    "NOT_STARTED", "STOP_REQUESTED", "DRAIN_STARTED", "DRAIN_COMPLETE",
    "OUTCOME_RECONCILE_STARTED", "OUTCOME_RECONCILE_COMPLETE", "REPLAY_STARTED",
    "REPLAY_COMPLETE", "SQLITE_CLEANUP_STARTED", "SQLITE_CLEANUP_COMPLETE",
    "FINAL_REPORT_WRITTEN", "CLOSED",
})
FINALIZATION_STATUSES = frozenset({"NOT_STARTED", "RUNNING", "COMPLETE", "FAILED"})


def _finalization_transition(
    paths: CampaignPathsV1, phase: str, *, status: str = "RUNNING",
    error: Mapping[str, Any] | None = None, **metadata: Any,
) -> dict[str, Any]:
    if phase not in FINALIZATION_PHASES or status not in FINALIZATION_STATUSES:
        raise ValueError("invalid finalization transition")
    previous = _optional_json(paths.finalization) or {}
    now = utc_now()
    # Preserve forensic facts recorded by an earlier phase (for example the
    # immutable replay boundary) unless the next phase explicitly replaces
    # them.  A finalization record is an audit trail, not a lossy heartbeat.
    preserved = {
        key: value for key, value in previous.items()
        if key not in {
            "schema_version", "campaign_id", "finalization_started_at",
            "finalization_phase", "finalization_completed_at",
            "finalization_status", "finalization_error", "admission_closed",
            "updated_at_utc",
        }
    }
    value = {
        "schema_version": "m3m3-prospective-calibration-finalization/v1",
        "campaign_id": paths.campaign_id,
        "finalization_started_at": previous.get("finalization_started_at", now),
        "finalization_phase": phase,
        "finalization_completed_at": now if status in {"COMPLETE", "FAILED"} else None,
        "finalization_status": status,
        "finalization_error": None if error is None else dict(error),
        "admission_closed": phase != "NOT_STARTED",
        "updated_at_utc": now,
        **preserved,
        **metadata,
    }
    _atomic_json(paths.finalization, value)
    return value


def _latest_provider_health(path: Path, *, strict: bool = False) -> dict[str, Any]:
    if not path.is_file():
        return {}
    result: dict[str, Any] = {}
    try:
        with closing(_readonly(path)) as connection:
            rows = connection.execute(
                """SELECT provider_name,observed_at_utc,status_json FROM feature_evidence_provider_health_v1
                   WHERE sequence IN (SELECT MAX(sequence) FROM feature_evidence_provider_health_v1 GROUP BY provider_name)
                   ORDER BY provider_name"""
            )
            for row in rows:
                result[str(row["provider_name"])] = {
                    "observed_at_utc": row["observed_at_utc"], **json.loads(row["status_json"])
                }
    except sqlite3.Error:
        if strict:
            raise
        return {}
    except ValueError:
        return {}
    return result


def _component_coverage(path: Path, *, strict: bool = False) -> dict[str, dict[str, int]]:
    if not path.is_file():
        return {}
    try:
        with closing(_readonly(path)) as connection:
            rows = connection.execute(
                """SELECT component_name,availability,COUNT(*) AS count
                     FROM feature_evidence_snapshot_v1 WHERE availability<>'PENDING'
                     GROUP BY component_name,availability ORDER BY component_name,availability"""
            )
            result: dict[str, dict[str, int]] = {}
            for row in rows:
                result.setdefault(str(row["component_name"]), {})[str(row["availability"])] = int(row["count"])
            return result
    except sqlite3.Error:
        if strict:
            raise
        return {}


def _temporal_audit(path: Path, *, strict: bool = False, tail: _CheckpointHealthTail | None = None) -> dict[str, Any]:
    checked = violations = unsafe = 0
    examples: list[str] = []
    scanned = False
    if path.is_file():
        try:
            with closing(_readonly(path)) as connection:
                if tail is None:
                    rows = connection.execute(
                        "SELECT snapshot_id,evaluated_at_utc,observed_at_utc,source_cutoff_utc,payload_json "
                        "FROM feature_evidence_snapshot_v1 WHERE availability<>'PENDING'"
                    )
                else:
                    identity, head, snapshot_id, previous = tail.previous(
                        connection, path, "feature_evidence_snapshot_v1",
                    )
                    checked, violations, unsafe = (previous.get(key, 0) for key in ("checked", "violations", "post_t_unsafe"))
                    examples = list(previous.get("examples", ()))
                    rows = connection.execute(
                        "SELECT rowid,snapshot_id,evaluated_at_utc,observed_at_utc,source_cutoff_utc,payload_json "
                        "FROM feature_evidence_snapshot_v1 WHERE availability<>'PENDING' AND rowid>? ORDER BY rowid",
                        (head,),
                    )
                for row in rows:
                    if tail is not None:
                        if checked % 64 == 0:
                            _checkpoint_time_left()
                        head, snapshot_id = row["rowid"], row["snapshot_id"]
                    checked += 1
                    payload = json.loads(row["payload_json"])
                    reasons = set(payload.get("reason_codes", ()))
                    if reasons & {"POST_T_UNSAFE", "NOT_SAFE_FOR_DECISION_AT_T"}:
                        unsafe += 1
                    if max(parse_utc(row["observed_at_utc"]), parse_utc(row["source_cutoff_utc"])) > parse_utc(row["evaluated_at_utc"]):
                        violations += 1
                        if len(examples) < 10:
                            examples.append(str(row["snapshot_id"]))
                scanned = True
        except (sqlite3.Error, ValueError) as error:
            if strict and isinstance(error, sqlite3.Error):
                raise
            violations += 1
            examples.append("FEATURE_EVIDENCE_AUDIT_FAILED")
    result = {
        "status": "COMPLETE" if scanned and checked else "INCOMPLETE",
        "checked": checked,
        "violations": violations,
        "post_t_unsafe": unsafe,
        "eligible_safe": checked - violations - unsafe,
        "examples": examples,
    }
    if tail is not None and scanned:
        tail.save(identity, head, snapshot_id, result)
    return result


_SIGNAL_METRICS = {
    "aggregate_score": "aggregate_score", "confidence": "decision_confidence",
    "probability": "decision_probability",
}


def _signal_values(row):
    meta = json.loads(row["content_json"]).get("meta", {})
    for key, field in _SIGNAL_METRICS.items():
        value = meta.get(field)
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            yield key, float(value)


def _signal_health(runtime_paths: Iterable[Path], *, on_read_error=None) -> dict[str, Any]:
    decisions: Counter[str] = Counter()
    risks: Counter[str] = Counter()
    samples: dict[str, list[float]] = {key: [] for key in _SIGNAL_METRICS}
    tokens: set[tuple[str, str]] = set()
    for root in runtime_paths:
        ledger = root / "ledger/shadow-decisions.sqlite3"
        try:
            if not ledger.is_file():
                continue
            with closing(_readonly(ledger)) as connection:
                for row in connection.execute(
                    "SELECT chain,token_address,analytical_decision,risk_decision,content_json "
                    "FROM shadow_decision_ledger_v1 ORDER BY sequence"
                ):
                    decisions[str(row["analytical_decision"])] += 1
                    risks[str(row["risk_decision"])] += 1
                    tokens.add((str(row["chain"]), str(row["token_address"])))
                    for key, value in _signal_values(row):
                        samples[key].append(value)
        except json.JSONDecodeError:
            continue
        except (sqlite3.Error, OSError) as error:
            if isinstance(error, sqlite3.Error) and on_read_error is None:
                continue
            if on_read_error is None:
                raise
            on_read_error(ledger, error)
            return {"status": UNKNOWN}

    def stats(values: list[float]) -> dict[str, Any]:
        if not values:
            return {"count": 0, "min": None, "max": None, "mean": None, "variance": None}
        mean = sum(values) / len(values)
        return {
            "count": len(values), "min": min(values), "max": max(values), "mean": mean,
            "variance": sum((value - mean) ** 2 for value in values) / len(values),
        }
    return {
        "decisions": dict(sorted(decisions.items())),
        "risk_decisions": dict(sorted(risks.items())),
        **{key: stats(values) for key, values in samples.items()},
        "unique_tokens": len(tokens),
    }


@dataclass
class _SignalMoments:
    count: int = 0
    mean: float = 0.0
    squared_deviations: float = 0.0
    minimum: float = float("inf")
    maximum: float = float("-inf")

    def add(self, value: float) -> None:
        self.count += 1
        delta = value - self.mean
        self.mean += delta / self.count
        self.squared_deviations += delta * (value - self.mean)
        self.minimum = min(self.minimum, value)
        self.maximum = max(self.maximum, value)

    def report(self) -> dict[str, Any]:
        if not self.count:
            return {"count": 0, "min": None, "max": None, "mean": None, "variance": None}
        return {"count": self.count, "min": self.minimum, "max": self.maximum,
                "mean": self.mean, "variance": self.squared_deviations / self.count}


class _SignalHealthTail:
    """Manager-local summary of the append-only decision ledgers."""

    def __init__(self) -> None:
        self.anchors: dict[Path, tuple[int, str]] = {}
        self.files: dict[Path, tuple[int, int]] = {}
        self.decisions: Counter[str] = Counter()
        self.risks: Counter[str] = Counter()
        self.tokens: set[tuple[str, str]] = set()
        self.metrics = {key: _SignalMoments() for key in _SIGNAL_METRICS}

    def refresh(self, runtime_paths: Iterable[Path], *, on_read_error=None) -> dict[str, Any]:
        roots = tuple(runtime_paths)
        files = {}
        for root in roots:
            path = root / "ledger/shadow-decisions.sqlite3"
            try:
                stat = path.stat()
            except FileNotFoundError:
                continue
            except OSError as error:
                if on_read_error is None:
                    raise
                on_read_error(path, error)
                return {"status": UNKNOWN}
            files[path] = (stat.st_dev, stat.st_ino)
        if any(files.get(path) != identity for path, identity in self.files.items()):
            self.__init__()
        try:
            for path in files:
                with closing(_readonly(path)) as connection:
                    connection.execute("BEGIN")
                    sequence, entry_hash = self.anchors.get(path, (0, ""))
                    if sequence:
                        anchor = connection.execute(
                            "SELECT entry_hash FROM shadow_decision_ledger_v1 WHERE sequence=?", (sequence,),
                        ).fetchone()
                        if anchor is None or anchor[0] != entry_hash:
                            raise sqlite3.DatabaseError("signal health ledger anchor changed")
                    for row in connection.execute(
                        "SELECT sequence,entry_hash,chain,token_address,analytical_decision,risk_decision,content_json "
                        "FROM shadow_decision_ledger_v1 WHERE sequence>? ORDER BY sequence", (sequence,),
                    ):
                        self.decisions[str(row["analytical_decision"])] += 1
                        self.risks[str(row["risk_decision"])] += 1
                        self.tokens.add((str(row["chain"]), str(row["token_address"])))
                        for key, value in _signal_values(row):
                            self.metrics[key].add(value)
                        sequence, entry_hash = row["sequence"], row["entry_hash"]
                    self.anchors[path] = (sequence, entry_hash)
        except (sqlite3.Error, json.JSONDecodeError):
            self.__init__()
            return _signal_health(roots, on_read_error=on_read_error)
        except OSError as error:
            self.__init__()
            if on_read_error is None:
                raise
            on_read_error(path, error)
            return {"status": UNKNOWN}
        self.files = files
        return {"decisions": dict(sorted(self.decisions.items())),
                "risk_decisions": dict(sorted(self.risks.items())), "unique_tokens": len(self.tokens),
                **{key: metric.report() for key, metric in self.metrics.items()}}


def _outcome_health(paths: CampaignPathsV1, *, on_read_error=None) -> dict[str, Any]:
    status: Counter[str] = Counter()
    horizons: Counter[str] = Counter()
    rows = 0
    for chain in paths.chains:
        db = paths.prospective_root(chain) / "outcomes/state/outcomes.sqlite3"
        try:
            if not db.is_file():
                continue
            with closing(_readonly(db)) as connection:
                for row in connection.execute(
                    "SELECT status,horizon_seconds,COUNT(*) AS count FROM outcome_observation_v1 "
                    "GROUP BY status,horizon_seconds"
                ):
                    status[str(row["status"])] += int(row["count"])
                    horizons[str(row["horizon_seconds"])] += int(row["count"])
                rows += int(connection.execute("SELECT COUNT(*) FROM outcome_observation_v1").fetchone()[0])
        except (sqlite3.Error, OSError) as error:
            if on_read_error is None:
                raise
            on_read_error(db, error)
            return {"status": UNKNOWN, "observations": UNKNOWN}
    return {"observations": rows, "by_status": dict(sorted(status.items())), "by_horizon": dict(sorted(horizons.items()))}


@dataclass
class _CheckpointHealthTail:
    """Volatile aggregates over append-only snapshots, rebuilt after reopen."""

    identity: tuple[int, int] | None = None
    head: int = 0
    snapshot_id: str | None = None
    summary: dict[str, Any] | None = None

    def previous(self, connection, path, table, *, count_key=None):
        connection.execute("BEGIN")
        stat_result = path.stat()
        identity = stat_result.st_dev, stat_result.st_ino
        if self.head and self.identity == identity:
            row = connection.execute(f"SELECT snapshot_id FROM {table} WHERE rowid=?", (self.head,)).fetchone()
            if row is not None and row["snapshot_id"] == self.snapshot_id:
                if count_key is None:
                    return identity, self.head, self.snapshot_id, self.summary
                # Count the retained prefix without reading snapshot payloads.
                # Appends after the head must not mask a deletion before it.
                total = connection.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
                appended = connection.execute(f"SELECT COUNT(*) FROM {table} WHERE rowid>?", (self.head,)).fetchone()[0]
                if total - appended == self.summary[count_key]:
                    return identity, self.head, self.snapshot_id, self.summary
        return identity, 0, None, {}

    def save(self, identity, head, snapshot_id, summary):
        self.identity, self.head, self.snapshot_id, self.summary = identity, head, snapshot_id, summary


def _market_health(path: Path, *, strict: bool = False, tail: _CheckpointHealthTail | None = None) -> dict[str, Any]:
    total = market_cap = liquidity = 0
    chains: Counter[str] = Counter()
    scanned = False
    if path.is_file():
        try:
            with closing(_readonly(path)) as connection:
                if tail is None:
                    rows = connection.execute(
                        "SELECT chain,snapshot_json FROM fused_v1_snapshots ORDER BY fused_at_utc,snapshot_id"
                    )
                else:
                    identity, head, snapshot_id, previous = tail.previous(
                        connection, path, "fused_v1_snapshots", count_key="total",
                    )
                    total = previous.get("total", 0)
                    market_cap = previous.get("market_cap_available", 0)
                    liquidity = previous.get("liquidity_available", 0)
                    chains.update(previous.get("chains", {}))
                    rows = connection.execute(
                        "SELECT rowid,snapshot_id,chain,snapshot_json FROM fused_v1_snapshots "
                        "WHERE rowid>? ORDER BY rowid", (head,),
                    )
                for row in rows:
                    if total % 64 == 0:
                        _checkpoint_time_left()
                    if tail is not None:
                        head, snapshot_id = row["rowid"], row["snapshot_id"]
                    total += 1
                    chains[str(row["chain"]).lower()] += 1
                    features = json.loads(row["snapshot_json"]).get("features", {})
                    market_cap += int(
                        isinstance(features.get("market_cap_usd"), Mapping)
                        and features["market_cap_usd"].get("availability") == "VALUE"
                    )
                    liquidity += int(
                        isinstance(features.get("liquidity_usd"), Mapping)
                        and features["liquidity_usd"].get("availability") == "VALUE"
                    )
                scanned = True
        except sqlite3.Error:
            if strict:
                raise
        except json.JSONDecodeError:
            if tail is not None:
                raise sqlite3.DatabaseError("MARKET_SNAPSHOT_JSON_INVALID") from None
            pass
    result = {
        "total": total,
        "market_cap_available": market_cap,
        "market_cap_coverage": 0.0 if not total else market_cap / total,
        "liquidity_available": liquidity,
        "liquidity_coverage": 0.0 if not total else liquidity / total,
        "chains": dict(sorted(chains.items())),
    }
    if tail is not None and scanned:
        tail.save(identity, head, snapshot_id, result)
    return result


def _sqlite_store_present(path: Path) -> bool:
    try:
        mode = path.stat().st_mode
    except FileNotFoundError:
        return False
    if not stat.S_ISREG(mode):
        raise OSError(f"SQLite store is not a regular file: {path}")
    return True


def _sqlite_integrity(paths: Iterable[Path], full_check: bool = True, *, cancelled=None) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for path in sorted(set(paths)):
        started = time.monotonic()
        key = path.as_posix()
        try:
            path = path.resolve()
            key = path.as_posix()
            if key in result or not _sqlite_store_present(path):
                continue
            with closing(_readonly(path, timeout=0.1) if cancelled is not None else _readonly(path)) as connection:
                if cancelled is not None:
                    connection.set_progress_handler(cancelled, 1024)
                    connection.execute("BEGIN")
                result[key] = {
                    "query_only": int(connection.execute("PRAGMA query_only").fetchone()[0]),
                    "quick_check": str(connection.execute("PRAGMA quick_check").fetchone()[0]),
                    "integrity_check": (
                        str(connection.execute("PRAGMA integrity_check").fetchone()[0])
                        if full_check else None
                    ),
                    "wal_present": path.with_name(path.name + "-wal").exists(),
                    "shm_present": path.with_name(path.name + "-shm").exists(),
                }
        except Exception as exc:
            _checkpoint_time_left()
            result[key] = {"error": type(exc).__name__}
        result[key]["elapsed_seconds"] = time.monotonic() - started
    return result


def _cleanup_stores(roots):
    return {
        item for root in roots if root.exists() for item in root.rglob("*.sqlite3")
        if not item.parent.name.endswith(COMPARISON_DIRECTORY_SUFFIX)
    }


def _cleanup_estimate(paths, sweep_seconds):
    """Price cleanup-only stores at the observed stop sweep's seconds per byte."""
    def size(path):
        wal = path.with_name(path.name + "-wal")
        return path.stat().st_size + (wal.stat().st_size if wal.is_file() else 0)

    swept = set(_checkpoint_stores(paths, strict_evidence=True))
    measured = sum(size(path) for path in swept if _sqlite_store_present(path))
    extra = _cleanup_stores((*paths.data_roots(), paths.root)) - swept
    additional = {path.relative_to(paths.repository_root).as_posix(): size(path) for path in sorted(extra)}
    # The next replay attempt may not exist yet. Allow for a full copy per
    # chain, even when the rolling seed is absent or only covers a prefix.
    replay_bytes = sum(
        size(path) for chain in paths.chains
        for path in (paths.runtime_root(chain) / "state/runtime.sqlite3",
                     paths.runtime_root(chain) / "ledger/shadow-decisions.sqlite3")
        if _sqlite_store_present(path)
    )
    return {"sweep_seconds": sweep_seconds, "sweep_bytes": measured,
            "manifest_bytes": certification.manifest.evidence_bytes(paths),
            "hash_bytes_per_second": certification.HASH_BYTES_PER_SECOND,
            "additional_store_bytes": additional, "projected_replay_bytes": replay_bytes}


def _checkpoint_stores(paths: CampaignPathsV1, *, strict_evidence: bool = False) -> list[Path]:
    chains = paths.chains
    return sorted({
        paths.market_db,
        paths.feature_root / "feature-evidence.sqlite3",
        paths.feature_root / "source-history.sqlite3",
        paths.developer_memory_db,
        *(paths.intake_root(chain) / "bridge-state.sqlite3" for chain in chains),
        *(paths.intake_root(chain) / "source-history.sqlite3" for chain in chains),
        *(paths.runtime_root(chain) / "state/runtime.sqlite3" for chain in chains),
        *(paths.runtime_root(chain) / "ledger/shadow-decisions.sqlite3" for chain in chains),
        *(paths.prospective_root(chain) / "capture-state.sqlite3" for chain in chains),
        *(paths.prospective_root(chain) / "outcomes/state/outcomes.sqlite3" for chain in chains),
        *(graph_artifacts_v1(paths, chains) if strict_evidence else ()),
    })


def _checkpoint_integrity_plan(paths: CampaignPathsV1, full_audit: bool, latest: Mapping[str, Any] | None = None,
                               *, strict_evidence: bool = False):
    stores = _checkpoint_stores(paths, strict_evidence=strict_evidence)
    if full_audit:
        return stores, True, None, None
    ordinal = latest.get("sqlite_integrity_rotation_next") if isinstance(latest, Mapping) else None
    if type(ordinal) is not int or not 0 <= ordinal < 2 * len(stores):
        ordinal = 0
    sweep, slot = divmod(ordinal, len(stores))
    return (stores[slot],), bool(sweep), ordinal, (ordinal + 1) % (2 * len(stores))


class _LiveIntegrityRotation:
    """Run one read-only rotation slot across live checkpoint attempts."""

    def __init__(self):
        self.worker = None
        self.job = None
        self.completed = None
        self.superseded_failures = []
        self.cancelled = threading.Event()
        self.market_health = _CheckpointHealthTail()
        self.temporal_audit = _CheckpointHealthTail()

    @staticmethod
    def _identity(path):
        try:
            info = path.stat()
            return info.st_dev, info.st_ino
        except FileNotFoundError:
            return None

    def poll(self, stores, full_check, slot):
        if self.worker is not None and self.worker.is_alive():
            return None
        job = (tuple(stores), full_check, slot)
        if self.completed is not None:
            observed, identities, scan_paths, result = self.completed
            if self.job == job and (identities is None or identities == tuple(self._identity(path) for path in stores)):
                return observed, {path: row.copy() for path, row in result.items()}
            _, old_full_check, old_slot = self.job
            for index, path in enumerate(scan_paths):
                if (row := result.get(path.as_posix())) is None:
                    continue
                for check, detail in _integrity_failure_details(row, old_full_check):
                    self.superseded_failures.append((path.as_posix(), check, detail, {
                        "store_identity": list(identities[index]) if identities and identities[index] is not None else None,
                        "scan_started_at_utc": observed, "rotation_slot": old_slot,
                    }))
        self.schedule(job)
        return None

    def schedule(self, job):
        if self.cancelled.is_set() or (self.worker is not None and self.worker.is_alive()):
            return
        self.job, self.completed = job, None
        self.worker = threading.Thread(target=self._scan, args=job[:2], daemon=True, name="checkpoint-integrity")
        self.worker.start()

    def _scan(self, stores, full_check):
        observed = identities = None
        scan_paths = stores
        try:
            observed = utc_now()
            scan_paths = tuple(path.resolve() for path in stores)
            identities = tuple(self._identity(path) for path in scan_paths)
            result = _sqlite_integrity(scan_paths, full_check, cancelled=self.cancelled.is_set)
        except BaseException as error:
            # A dead worker must publish a failure even for exceptions outside Exception.
            observed = observed or canonical_utc(datetime.now(timezone.utc).isoformat())
            result = {path.as_posix(): {"error": type(error).__name__} for path in scan_paths}
        self.completed = (observed, identities, scan_paths, result)

    def stop(self):
        self.cancelled.set()
        if self.worker is not None:
            self.worker.join(timeout=LIVE_CHECKPOINT_RESUME_SECONDS)
            if self.worker.is_alive():
                raise TimeoutError("LIVE_SQLITE_INTEGRITY_READER_STILL_ACTIVE")


def _valid_failure_row(row: Any) -> bool:
    return (
        isinstance(row, dict)
        and isinstance(row.get("path"), str) and bool(row["path"])
        and row.get("check") in ("quick", "integrity", "read", "history")
        and (
            row["check"] == "history"
            or isinstance(row.get("first_checkpoint_id"), str) and isinstance(row.get("last_checkpoint_id"), str)
        )
        and any(isinstance(row.get(key), str) for key in ("last_error", "last_result"))
        and ("superseded" not in row or isinstance(row["superseded"], list))
        and all(isinstance(row[key], str) for key in (
            "first_checkpoint_id", "last_checkpoint_id", "last_error", "last_result",
        ) if key in row)
    )


def _malformed_failure_rows(checkpoint: Mapping[str, Any]) -> list[Any]:
    rows = checkpoint.get("sqlite_integrity_failures", [])
    if not isinstance(rows, list):
        return [rows]
    return [row for row in rows if not _valid_failure_row(row)]


_ARCHIVE_CANDIDATES = 8
_CHECKPOINT_ID = re.compile(r"[A-Za-z0-9_-]+")
_CHECKPOINT_HISTORY_CONFLICT = "CHECKPOINT_INTEGRITY_HISTORY_AMBIGUOUS"
_CHECKPOINT_HISTORY_MIXED = "CHECKPOINT_INTEGRITY_HISTORY_MIXED_VERSION"
_CHECKPOINT_SEQUENCE_UNAVAILABLE = "CHECKPOINT_PUBLICATION_SEQUENCE_UNAVAILABLE"
_FINAL_PROCESS_UNKNOWN = "FINAL_PROCESS_DIAGNOSTICS_UNAVAILABLE"
_FINAL_PROCESS_ACTIVE = "FINAL_PROCESSES_STILL_ACTIVE"


def _sequence_in_id(checkpoint_id: str) -> int:
    prefix, separator, _ = checkpoint_id.partition("-")
    return int(prefix) if separator and len(prefix) == 20 and prefix.isascii() and prefix.isdecimal() else 0


def _conflicting_archive_id(sequence: int, digest: str) -> str:
    # Keep archive filenames within the legacy length on Windows.
    return f"{sequence:020d}-x{digest[:42]}" if sequence else f"x{digest[:63]}"


def _load_checkpoint(paths: CampaignPathsV1, source: Path, *, strict_io: bool = False) -> dict[str, Any] | None:
    try:
        checkpoint = _read_json(source)
        parse_utc(checkpoint["recorded_at_utc"])
        checkpoint_id = checkpoint["checkpoint_id"]
        sequence = checkpoint.get("publication_seq", 0)
        stores = checkpoint.get("stores_seen")
        digest = checkpoint.get("checkpoint_digest")
        if (
            checkpoint.get("schema_version") == CHECKPOINT_SCHEMA
            and checkpoint.get("campaign_id") == paths.campaign_id
            and isinstance(checkpoint_id, str) and _CHECKPOINT_ID.fullmatch(checkpoint_id)
            and type(sequence) is int and sequence >= 0
            and ("publication_seq" not in checkpoint or sequence > 0)
            and _sequence_in_id(checkpoint_id) in (0, sequence)
            and isinstance(digest, str)
            and (source == paths.checkpoint_latest or source.stem in (
                checkpoint_id, _conflicting_archive_id(sequence, digest),
            ))
            and (sequence == 0 or isinstance(stores, dict))
            and ("stores_seen" not in checkpoint or isinstance(stores, dict) and all(
                path and type(first_seen) is int and 0 <= first_seen <= sequence
                for path, first_seen in stores.items()
            ))
            and digest == canonical_digest({
                key: value for key, value in checkpoint.items() if key != "checkpoint_digest"
            })
        ):
            return checkpoint
    except FileNotFoundError:
        pass
    except OSError:
        if strict_io:
            raise
    except (ValueError, KeyError, TypeError, RecursionError, OverflowError):
        pass
    return None


def _load_checkpoint_reference(paths: CampaignPathsV1, checkpoint_id: Any) -> dict[str, Any] | None:
    if isinstance(checkpoint_id, str) and _CHECKPOINT_ID.fullmatch(checkpoint_id):
        return _load_checkpoint(paths, paths.checkpoint_dir / f"{checkpoint_id}.json")
    return None


def _checkpoint_store_evidence(paths: CampaignPathsV1, checkpoint: Mapping[str, Any]) -> set[str]:
    """Translate positive legacy evidence and explicit store rows into store names."""
    def mapping(value):
        return value if isinstance(value, Mapping) else {}

    def positive(value):
        return type(value) is int and value > 0

    stores = set(mapping(checkpoint.get("sqlite_integrity")))
    failures = checkpoint.get("sqlite_integrity_failures", [])
    if isinstance(failures, list):
        stores.update(row["path"] for row in failures if _valid_failure_row(row) and row["check"] != "history")
    durable = mapping(checkpoint.get("durable_counts"))
    if positive(durable.get("market_fused_snapshots")) or positive(mapping(checkpoint.get("market_health")).get("total")):
        stores.add(paths.market_db.as_posix())
    if any(positive(durable.get(key)) for key in ("feature_snapshots_final", "feature_snapshots_pending")) or (
        mapping(checkpoint.get("identity_audit")).get("duplicate_final_snapshots") == 0
    ):
        stores.add((paths.feature_root / "feature-evidence.sqlite3").as_posix())
    # The old outcome total was across both chains, so it cannot identify a
    # store by itself. The per-chain identity audit identifies positive orphans.
    identity = mapping(mapping(checkpoint.get("identity_audit")).get("chains"))
    reports = mapping(checkpoint.get("chain_reports"))
    for chain in paths.chains:
        report = mapping(reports.get(chain))
        audit = mapping(identity.get(chain))
        if positive(report.get("intake_triggers")):
            stores.add((paths.intake_root(chain) / "bridge-state.sqlite3").as_posix())
        if positive(report.get("ledger_entries")) or positive(mapping(durable.get("ledger_entries")).get(chain)):
            stores.add((paths.runtime_root(chain) / "ledger/shadow-decisions.sqlite3").as_posix())
        if positive(audit.get("runtime_commits_missing_in_ledger")):
            stores.add((paths.runtime_root(chain) / "state/runtime.sqlite3").as_posix())
        if positive(audit.get("outcomes_missing_ledger_parent")):
            stores.add((paths.prospective_root(chain) / "outcomes/state/outcomes.sqlite3").as_posix())
        if positive(audit.get("acquisition_history_missing_in_intake")):
            stores.add((paths.feature_root / "source-history.sqlite3").as_posix())
    return stores


def _store_identity(path: str) -> str:
    return os.path.normcase(path).replace("\\", "/") if os.name == "nt" else path


def _merge_seen(target: dict[str, int], source: Mapping[str, int]) -> None:
    for path, sequence in source.items():
        path = _store_identity(path)
        target[path] = min(target.get(path, sequence), sequence)


def _archive_entry(source: Path, checkpoint: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "archive": source.name, "seq": checkpoint.get("publication_seq", 0),
        "id": checkpoint["checkpoint_id"], "digest": checkpoint["checkpoint_digest"],
    }


class _CheckpointHistory:
    """Verified predecessor, cumulative store evidence and bounded archive index."""

    def __init__(self, paths: CampaignPathsV1) -> None:
        self.paths = paths
        self.latest = _load_checkpoint(paths, paths.checkpoint_latest)
        self.stores_seen: dict[str, int] = {}
        self.archive_bytes = 0
        self.archives: dict[Path, dict[str, Any]] = {}
        self.has_archive = False
        self.error = None
        self._rebuild = False
        self._fallback = False
        published_id = (_optional_json(paths.lifecycle) or {}).get("last_checkpoint_id")
        self.published_id = published_id
        self.named_sequence = _sequence_in_id(published_id) if isinstance(published_id, str) else 0
        scan_failed = False
        try:
            self._recover_archives()
        except OSError:
            scan_failed = True
            self.error = "CHECKPOINT_INTEGRITY_HISTORY_UNREADABLE"
        if self.latest and not scan_failed:
            # A valid latest can be the sole surviving evidence, even
            # when it is older than the selected predecessor.
            self._preserve_latest()
        verified = list(self.archives.values())
        if self.latest:
            verified.append(self.latest)
        if not verified and (self.has_archive or paths.checkpoint_latest.exists() or paths.checkpoint_index.exists()):
            self.error = "CHECKPOINT_INTEGRITY_HISTORY_UNREADABLE"
        if self.error is None and published_id and not any(
            candidate["checkpoint_id"] == published_id for candidate in verified
        ):
            if not self._lifecycle_checkpoint():
                self.error = "CHECKPOINT_INTEGRITY_HISTORY_REGRESSED"

        def order(candidate):
            sequence = candidate.get("publication_seq", 0)
            return sequence, parse_utc(candidate["recorded_at_utc"]) if not sequence else None

        groups = {}
        for candidate in verified:
            groups.setdefault(order(candidate), {})[candidate["checkpoint_digest"]] = candidate
        newest = max(groups, default=None)
        peers = list(groups.get(newest, {}).values())
        self.predecessor = min(peers, key=lambda candidate: (
            candidate["checkpoint_id"] != published_id, candidate["checkpoint_id"],
        ), default={})
        sequence = max((candidate.get("publication_seq", 0) for candidate in verified), default=0)
        self.sequence_unavailable = scan_failed or (not sequence and bool(self.named_sequence or self.error))
        self.high_water = max(sequence, self.named_sequence)
        legacy_head = None
        if sequence and isinstance(published_id, str) and not _sequence_in_id(published_id):
            legacy_head = next((candidate for candidate in verified
                                if candidate["checkpoint_id"] == published_id), None) or self._lifecycle_checkpoint()
        self.legacy_head_digest = self.predecessor.get("legacy_head_digest")
        if sequence and self.latest and not self.latest.get("publication_seq") and (
            not legacy_head or legacy_head["checkpoint_digest"] == self.legacy_head_digest
        ):
            legacy_head = self.latest
        if not sequence and self.predecessor:
            self.legacy_head_digest = self.predecessor["checkpoint_digest"]
        mixed = bool(legacy_head and not legacy_head.get("publication_seq")
                     and legacy_head["checkpoint_digest"] != self.legacy_head_digest)
        if mixed:
            self.legacy_head_digest = legacy_head["checkpoint_digest"]
            verified.append(legacy_head)
        conflicts = [group for group in groups.values() if len(group) > 1]
        if newest and newest[0] == 0 and self.latest and (
            self.latest["checkpoint_id"] == published_id and order(self.latest) < newest
        ):
            # Pre-sequence writers could move timestamps backward. When the
            # lifecycle and latest agree on a publication, keep its cursor and
            # fail closed on the disagreement with the old timestamp order.
            conflicts.append(groups[order(self.latest)])
            self.predecessor = self.latest
        self.recorded_at = max((parse_utc(candidate["recorded_at_utc"]) for candidate in verified), default=None)
        for candidate in verified:
            if candidate.get("publication_seq", 0) == 0:
                _merge_seen(self.stores_seen, dict.fromkeys(_checkpoint_store_evidence(paths, candidate), 0))
            _merge_seen(self.stores_seen, candidate.get("stores_seen", {}))
        if conflicts or self.error or mixed:
            failures = []
            evidence = verified if self._fallback else peers
            relevant = {candidate["checkpoint_digest"]: candidate for candidate in evidence}
            if mixed:
                relevant[legacy_head["checkpoint_digest"]] = legacy_head
            for group in conflicts:
                relevant.update(group)
            for candidate in relevant.values():
                rows = candidate.get("sqlite_integrity_failures", [])
                failures.extend(rows if isinstance(rows, list) else [rows])
            for reason in (self.error, _CHECKPOINT_HISTORY_CONFLICT if conflicts else None,
                           _CHECKPOINT_HISTORY_MIXED if mixed else None):
                if reason:
                    failures.append({
                        "path": f"checkpoint-history:{reason}" if reason == _CHECKPOINT_HISTORY_MIXED
                        else paths.checkpoint_dir.as_posix(),
                        "check": "history", "last_error": reason,
                    })
            self.predecessor = {**self.predecessor, "sqlite_integrity_failures": failures}
        elif self._rebuild and sequence and self.archives:
            self._write_index()
        self.archive_stamp = self._directory_stamp()

    def _lifecycle_checkpoint(self) -> dict[str, Any] | None:
        return _load_checkpoint_reference(self.paths, self.published_id)

    def _directory_stamp(self) -> int:
        try:
            return self.paths.checkpoint_dir.stat().st_mtime_ns
        except FileNotFoundError:
            return 0

    def _read_index(self) -> bool:
        try:
            index = _read_json(self.paths.checkpoint_index)
            checksum = index.pop("index_digest")
            if (
                index["directory_stamp"] != self._directory_stamp()
                or type(index["archive_bytes"]) is not int or index["archive_bytes"] < 0
                or checksum != canonical_digest(index)
                or not isinstance(index["entries"], list)
                or not 1 <= len(index["entries"]) <= _ARCHIVE_CANDIDATES
            ):
                return False
            verified = {}
            for entry in index["entries"]:
                name = entry["archive"]
                if not isinstance(name, str) or not name.endswith(".json") or not _CHECKPOINT_ID.fullmatch(name[:-5]):
                    return False
                source = self.paths.checkpoint_dir / name
                checkpoint = _load_checkpoint(self.paths, source)
                if not checkpoint or _archive_entry(source, checkpoint) != entry or not entry["seq"]:
                    return False
                verified[source] = checkpoint
            head_seq = max(candidate["publication_seq"] for candidate in verified.values())
            lifecycle_checkpoint = None
            if self.published_id and not any(
                candidate["checkpoint_id"] == self.published_id for candidate in verified.values()
            ):
                lifecycle_checkpoint = self._lifecycle_checkpoint()
            if max((self.latest or {}).get("publication_seq", 0),
                   (lifecycle_checkpoint or {}).get("publication_seq", 0), self.named_sequence) > head_seq:
                return False
            self.archives = verified
            self.archive_bytes = index["archive_bytes"]
            self.has_archive = True
            return True
        except (OSError, ValueError, KeyError, TypeError, RecursionError):
            return False

    def _recover_archives(self) -> None:
        self._rebuild = not self._read_index()
        if not self._rebuild:
            return
        numbered = []
        legacy = []
        try:
            entries = os.scandir(self.paths.checkpoint_dir)
        except FileNotFoundError:
            return
        with entries:
            for entry in entries:
                if not entry.is_file():
                    continue
                self.archive_bytes += entry.stat().st_size
                if not entry.name.endswith(".json"):
                    continue
                self.has_archive = True
                if not _CHECKPOINT_ID.fullmatch(entry.name[:-5]):
                    continue
                source = Path(entry.path)
                sequence = _sequence_in_id(entry.name[:-5])
                if sequence:
                    self.named_sequence = max(self.named_sequence, sequence)
                    numbered.append((sequence, source))
                else:
                    legacy.append(source)
        newest = nlargest(_ARCHIVE_CANDIDATES, numbered)
        candidates = {source for sequence, source in numbered if sequence >= newest[-1][0]} if newest else set()
        for source in sorted(candidates):
            if checkpoint := _load_checkpoint(self.paths, source):
                self.archives[source] = checkpoint
            elif not self.latest or source.stem != self.latest["checkpoint_id"]:
                self._fallback = True
        if self._fallback:
            self.error = "CHECKPOINT_INTEGRITY_HISTORY_UNREADABLE"
            for _, source in numbered:
                if source not in candidates and (checkpoint := _load_checkpoint(self.paths, source)):
                    self.archives[source] = checkpoint
        if self._fallback or not self.archives:
            # Legacy names have no order or cumulative presence. Verify them
            # once at upgrade, then persist that evidence in the first new report.
            for source in sorted(legacy):
                if checkpoint := _load_checkpoint(self.paths, source):
                    self.archives[source] = checkpoint
        if lifecycle := self._lifecycle_checkpoint():
            head_seq = max((row.get("publication_seq", 0) for row in self.archives.values()), default=0)
            if lifecycle.get("publication_seq", 0) > head_seq:
                source = self.paths.checkpoint_dir / f"{self.published_id}.json"
                self.archives[source] = lifecycle

    def _preserve_latest(self) -> None:
        self._preserve_archive(self.latest)

    def _preserve_archive(self, checkpoint: dict[str, Any]) -> None:
        source = self.paths.checkpoint_dir / f"{checkpoint['checkpoint_id']}.json"
        existing = self.archives.get(source) or _load_checkpoint(self.paths, source, strict_io=True)
        if existing:
            self.archives[source] = existing
            if existing["checkpoint_digest"] == checkpoint["checkpoint_digest"]:
                return
            variant_id = _conflicting_archive_id(checkpoint.get("publication_seq", 0), checkpoint["checkpoint_digest"])
            source = source.with_name(f"{variant_id}.json")
            if variant := self.archives.get(source) or _load_checkpoint(self.paths, source, strict_io=True):
                if variant["checkpoint_digest"] != checkpoint["checkpoint_digest"]:
                    raise OSError("conflicting checkpoint archive name collision")
                self.archives[source] = variant
                return
        self._write_archive(source, checkpoint)
        self._rebuild = True

    def _write_archive(self, source: Path, checkpoint: dict[str, Any]) -> None:
        # Invalidate before changing history. Interruption at any later write
        # leaves a missing index or an independently verifiable archive head.
        self.paths.checkpoint_index.unlink(missing_ok=True)
        try:
            self.archive_bytes -= source.stat().st_size
        except FileNotFoundError:
            pass
        _atomic_json(source, checkpoint)
        self.archive_bytes += source.stat().st_size
        self.archives[source] = checkpoint

    def _write_index(self) -> None:
        sequence = max(checkpoint.get("publication_seq", 0) for checkpoint in self.archives.values())
        entries = [
            _archive_entry(source, checkpoint) for source, checkpoint in self.archives.items()
            if checkpoint.get("publication_seq", 0) == sequence
        ]
        if len({entry["digest"] for entry in entries}) != 1:
            # A reliable index must never select just one side of a conflict.
            self.paths.checkpoint_index.unlink(missing_ok=True)
            return
        index = {
            "directory_stamp": self._directory_stamp(), "archive_bytes": self.archive_bytes,
            "entries": entries[:_ARCHIVE_CANDIDATES],
        }
        index["index_digest"] = canonical_digest(index)
        _atomic_json(self.paths.checkpoint_index, index)

    def publish(self, checkpoint: dict[str, Any]) -> None:
        source = self.paths.checkpoint_dir / f"{checkpoint['checkpoint_id']}.json"
        if self._directory_stamp() != self.archive_stamp or source.exists():
            current = _CheckpointHistory(self.paths)
            current._preserve_archive(checkpoint)
            self.paths.checkpoint_index.unlink(missing_ok=True)
            raise RuntimeError(_CHECKPOINT_HISTORY_CONFLICT)
        self._write_archive(source, checkpoint)
        self._write_index()
        _atomic_json(self.paths.checkpoint_latest, checkpoint)


def _checkpoint_history_source(paths: CampaignPathsV1, *, include_stores: bool = False) -> Mapping[str, Any]:
    with ProspectiveCampaignWriterGuardV1(paths.checkpoint_index):
        history = _CheckpointHistory(paths)
    if include_stores:
        return {**history.predecessor, "stores_seen": history.stores_seen}
    return history.predecessor


def _checkpoint_cadence(paths, started_at_utc, cutoff_utc, interval, check_budget):
    start, cutoff = parse_utc(started_at_utc), parse_utc(cutoff_utc)
    observed = set()
    for path in paths.checkpoint_dir.glob("*.json"):
        check_budget()
        checkpoint = _load_checkpoint(paths, path, strict_io=True)
        if checkpoint is None:
            raise ValueError("CLOSE_CHECKPOINT_CADENCE_UNVERIFIABLE")
        at = parse_utc(checkpoint["recorded_at_utc"])
        if start <= at < cutoff:
            observed.add(at)
    boundaries = [start, *sorted(observed), cutoff]
    gap, before, after = max(
        ((b - a).total_seconds(), a, b) for a, b in zip(boundaries, boundaries[1:])
    )
    return {
        "interval_seconds": interval, "live_publications": len(observed),
        "longest_gap_seconds": gap, "gap_exceeds_twice_interval": gap > 2 * interval,
        "gap_start_utc": canonical_utc(before.isoformat()), "gap_end_utc": canonical_utc(after.isoformat()),
    }


def _integrity_failure_details(row, full_check):
    for check in (("quick", "integrity") if full_check else ("quick",)):
        if "error" in row:
            yield check, {"last_error": row["error"]}
        elif row[f"{check}_check"] != "ok":
            yield check, {"last_result": row[f"{check}_check"]}


def _checkpoint_integrity_history(
    checkpoint: dict[str, Any], latest: Mapping[str, Any], integrity: Mapping[str, Any],
    *, full_check: bool, full_audit: bool, read_errors: Mapping[str, str], superseded_failures=(),
) -> None:
    """Carry unresolved failures forward and record recoveries in the full audit that verified them."""
    checkpoint_id = checkpoint["checkpoint_id"]
    previous = latest.get("sqlite_integrity_failures", [])
    malformed = _malformed_failure_rows(latest)
    failures = {
        (_store_identity(row["path"]) if row["check"] != "history" else row["path"], row["check"]): row
        for row in previous if _valid_failure_row(row)
    } if isinstance(previous, list) else {}
    for row in malformed:
        row_json = json.dumps(row, sort_keys=True)
        path = f"checkpoint-history:{canonical_digest({'row': row_json})}"
        failures[path, "history"] = {
            "path": path, "check": "history", "malformed": True, "original_row_json": row_json,
            "last_error": "MALFORMED_CHECKPOINT_INTEGRITY_FAILURE",
        }
    clearances = []
    failed = bool(read_errors) or any(check == "history" for _, check in failures)
    conflicting_history = any(
        row.get("last_error") == _CHECKPOINT_HISTORY_CONFLICT for row in failures.values()
    )
    read_error_stores = {_store_identity(path) for path in read_errors}
    checks = ("quick", "integrity") if full_check else ("quick",)

    def record_failure(path, check, detail, *, superseded=None):
        nonlocal failed
        failed = True
        key = (_store_identity(path), check)
        previous_row = failures.get(key, {})
        observations = previous_row.get("superseded", [])
        if superseded is not None:
            observations = [*observations, {**superseded, **detail}]
        failures[key] = {
            "path": path,
            "check": check,
            "first_checkpoint_id": previous_row.get("first_checkpoint_id", checkpoint_id),
            "last_checkpoint_id": checkpoint_id,
            **detail,
        }
        if observations:
            failures[key]["superseded"] = observations

    for path, check, detail, observation in superseded_failures:
        record_failure(path, check, detail, superseded=observation)
    for path, row in integrity.items():
        identity = _store_identity(path)
        for check, detail in _integrity_failure_details(row, full_check):
            record_failure(path, check, detail)
        if full_audit and not conflicting_history and identity not in read_error_stores and row.get("quick_check") == row.get("integrity_check") == "ok":
            for check in (*checks, "read"):
                key = (identity, check)
                if key in failures:
                    clearances.append({**failures.pop(key), "cleared_checkpoint_id": checkpoint_id})
    for path, error in read_errors.items():
        key = (_store_identity(path), "read")
        failures[key] = {
            "path": path, "check": "read",
            "first_checkpoint_id": failures.get(key, {}).get("first_checkpoint_id", checkpoint_id),
            "last_checkpoint_id": checkpoint_id,
            "last_error": error,
        }
    checkpoint["sqlite_integrity_status"] = "FAILED" if failed else "COMPLETE"
    checkpoint["sqlite_integrity_failures"] = list(failures.values())
    checkpoint["sqlite_integrity_clearances"] = clearances


class _CheckpointDrainDeferred(Exception):
    """The cooperative checkpoint drain budget has expired."""


def _checkpoint_time_left() -> float | None:
    deadline = _live_checkpoint_deadline.get()
    if deadline is None:
        return None
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise _CheckpointDrainDeferred
    return remaining


def _check_drain_budget(should_yield) -> None:
    if should_yield is not None and should_yield():
        raise _CheckpointDrainDeferred


def _column_values(
    path: Path, table: str, column: str, where: str = "", *, should_yield=None, strict: bool = False,
) -> set[str]:
    _check_drain_budget(should_yield)
    if not path.is_file():
        return set()
    try:
        with closing(_readonly(path)) as connection:
            if should_yield is not None:
                connection.set_progress_handler(should_yield, 1024)
            return {str(row[0]) for row in connection.execute(
                f'SELECT "{column}" FROM "{table}" {where}'
            ) if row[0] is not None}
    except sqlite3.Error:
        _check_drain_budget(should_yield)
        if strict:
            raise
        return set()


def _missing_acquisition_history(
    path: Path, history_path: Path, source_identities: set[str], *, should_yield=None, strict: bool = False,
) -> set[str]:
    _check_drain_budget(should_yield)
    if not path.is_file():
        return set()
    try:
        with closing(_readonly(path)) as connection, ExitStack() as readers:
            if should_yield is not None:
                connection.set_progress_handler(should_yield, 1024)
            rows = connection.execute(
                """SELECT snapshot_id,payload_json FROM feature_evidence_snapshot_v1
                   WHERE availability IN ('AVAILABLE','PARTIAL') ORDER BY snapshot_id"""
            )
            result: set[str] = set()
            history = None
            for row in rows:
                _check_drain_budget(should_yield)
                snapshot_id = str(row["snapshot_id"])
                try:
                    payload = json.loads(row["payload_json"])
                    reasons = set(payload.get("reason_codes", ()))
                    references = [ref.removeprefix(LEGACY_HISTORY_REFERENCE)
                                  for ref in payload.get("raw_evidence_references", ())
                                  if ref.startswith(LEGACY_HISTORY_REFERENCE)]
                except (AttributeError, TypeError, ValueError):
                    result.add(snapshot_id)
                    continue
                if reasons & {"POST_T_UNSAFE", "NOT_SAFE_FOR_DECISION_AT_T"}:
                    continue
                if not references and snapshot_id in source_identities:
                    continue
                if references or CACHE_OBSERVATION_REUSED in reasons:
                    try:
                        # Only explicit references and cache reuse need a history lookup.
                        if history is None and history_path.is_file():
                            history = readers.enter_context(SignalSourceHistoryReaderV1(history_path))
                        matched = history is not None and len(references) <= 1 and history.match_acquisition(
                            component=payload["component_name"], chain=payload["chain"], network=payload["network"],
                            token_address=payload["token_address"], observed_at_utc=payload["observed_at_utc"],
                            evaluated_at_utc=payload["evaluated_at_utc"], source_name=payload["source"],
                            values=payload["normalized_feature_values"], record_id=next(iter(references), None),
                        )
                    except (KeyError, AttributeError, TypeError, ValueError):
                        matched = False
                    if not matched:
                        result.add(snapshot_id)
                else:
                    result.add(snapshot_id)
            return result
    except sqlite3.Error:
        _check_drain_budget(should_yield)
        if strict:
            raise
        return set()


def _captured_acquisition_ids(path, intake_records, *, should_yield=None, strict=False):
    _check_drain_budget(should_yield)
    if not path.is_file():
        return set()
    try:
        with closing(_readonly(path)) as connection:
            if should_yield is not None:
                connection.set_progress_handler(should_yield, 1024)
            return {source_id for source_id, capture_id in connection.execute(
                """SELECT source_row_id,json_extract(metadata_json,'$.history_record_ids[0]')
                   FROM decision_intake_processed_source_v1
                   WHERE source_name='SOURCE_HISTORY' AND json_array_length(metadata_json,'$.history_record_ids')=1"""
            ) if capture_id in intake_records}
    except sqlite3.Error:
        _check_drain_budget(should_yield)
        if strict:
            raise
        return set()


def _identity_audit(
    paths: CampaignPathsV1, *, should_yield=None, on_read_error=None, strict: bool = False, acquired_highwaters=None,
) -> dict[str, Any]:
    feature_db = paths.feature_root / "feature-evidence.sqlite3"
    acquired_history_db = paths.feature_root / "source-history.sqlite3"
    unavailable = False

    def read(path, reader, *args):
        nonlocal unavailable
        try:
            return reader(path, *args, should_yield=should_yield, strict=strict or on_read_error is not None)
        except (OSError, sqlite3.Error) as error:
            if on_read_error is None:
                raise
            on_read_error(path, error)
            unavailable = True
            return set()

    def values(path, table, column, where=""):
        return read(path, _column_values, table, column, where)

    acquisition_sources = values(
        acquired_history_db, "signal_source_history_v1", "source_identity",
    )
    missing_history = read(feature_db, _missing_acquisition_history, acquired_history_db, acquisition_sources)
    result: dict[str, Any] = {
        "feature_snapshot_to_source_history_missing": len(missing_history),
        "chains": {},
    }
    total_failures = len(missing_history)
    for chain in paths.chains:
        intake_history = paths.intake_root(chain) / "source-history.sqlite3"
        intake_state = paths.intake_root(chain) / "bridge-state.sqlite3"
        runtime_state = paths.runtime_root(chain) / "state/runtime.sqlite3"
        ledger_db = paths.runtime_root(chain) / "ledger/shadow-decisions.sqlite3"
        outcome_db = paths.prospective_root(chain) / "outcomes/state/outcomes.sqlite3"
        highwater = (acquired_highwaters or {}).get(chain)
        acquired_records = values(
            acquired_history_db, "signal_source_history_v1", "record_id",
            f"WHERE chain='{chain}'" + ("" if highwater is None else f" AND rowid<={highwater}"),
        )
        intake_records = values(intake_history, "signal_source_history_v1", "record_id")
        missing_intake = acquired_records - intake_records
        if missing_intake:
            # Copying a producer-stamped record at its receipt changes its history ID.
            missing_intake -= read(intake_state, _captured_acquisition_ids, intake_records)
        intake_triggers = values(intake_state, "decision_intake_trigger_v1", "trigger_id")
        runtime_triggers = values(runtime_state, "shadow_decision_trigger_v1", "trigger_id")
        runtime_evaluations = values(
            runtime_state, "shadow_decision_runtime_item_v1", "evaluation_id",
            "WHERE state='LEDGER_COMMITTED'",
        )
        ledger_evaluations = values(ledger_db, "shadow_decision_ledger_v1", "evaluation_id")
        ledger_entries = values(ledger_db, "shadow_decision_ledger_v1", "ledger_entry_id")
        outcome_entries = values(outcome_db, "outcome_observation_v1", "ledger_entry_id")
        _check_drain_budget(should_yield)
        anti = {
            "acquisition_history_missing_in_intake": len(missing_intake),
            "intake_triggers_missing_in_runtime": len(intake_triggers - runtime_triggers),
            "runtime_commits_missing_in_ledger": len(runtime_evaluations - ledger_evaluations),
            "ledger_entries_missing_runtime_commit": len(ledger_evaluations - runtime_evaluations),
            "outcomes_missing_ledger_parent": len(outcome_entries - ledger_entries),
        }
        if (_optional_json(paths.contract) or {}).get("policy", {}).get("signal_validity_seconds") is not None:
            expired_ids = values(
                runtime_state, "shadow_decision_runtime_item_v1", "trigger_id", "WHERE state='EXPIRED'",
            )
            expired_evaluations = values(
                runtime_state, "shadow_decision_runtime_item_v1", "evaluation_id", "WHERE state='EXPIRED'",
            )
            anti.update(
                expired_missing_intake_trigger=len(expired_ids - intake_triggers),
                expired_missing_runtime_trigger=len(expired_ids - runtime_triggers),
                expired_with_ledger_effect=len(expired_evaluations & ledger_evaluations),
            )
        anti["failures"] = sum(anti.values())
        total_failures += int(anti["failures"])
        result["chains"][chain] = anti
    _check_drain_budget(should_yield)
    if unavailable:
        return {"status": UNKNOWN, "failures": UNKNOWN}
    result["failures"] = total_failures
    result["status"] = "MATCH" if total_failures == 0 else "MISMATCH"
    return result


def _strict_identity_checkpoint(paths, *, check_budget=None, work_until=None, close=False, market_through=None):
    state = paths.root / "reports/evidence-prefix.json"
    previous = _read_json(state) if state.is_file() else None
    if work_until is None:
        work_until = _live_checkpoint_deadline.get()
    should_yield = None if work_until is None else lambda: time.monotonic() >= work_until
    policy = _policy_from_contract(_read_campaign_contract(paths.contract))
    proof = campaign_evidence_proof_v1(
        paths, policy.chains, previous=previous, close=close, check_budget=check_budget, should_yield=should_yield,
        market_through=market_through,
    )
    streams = proof["streams"]
    source_cuts = {role: None if streams[role]["cut"] is None else streams[role]["cursor"]["position"]
                   for role in ("market", "feature")}
    market_excluded = {row["position"] for row in streams["market"]["cursor"].get("not_admitted", ())}
    anchors = (previous or {}).get("graph_anchors", {})
    graph = (previous or {}).get("graph", {})
    heads = {}
    if graph.get("status") != "MISMATCH":
        graph, heads = checkpoint_graph_v1(
            paths, policy.chains, utc_now, source_cuts=source_cuts, minimum_free_disk_bytes=policy.minimum_free_disk_bytes,
            check_budget=check_budget, should_yield=should_yield, anchors=anchors, market_excluded=market_excluded,
        )
    proof.update(
        graph=graph, graph_heads=heads or (previous or {}).get("graph_heads", {}),
        graph_anchors={**anchors, **graph.get("anchors", {})},
    )
    if graph["status"] != "MATCH":
        proof["failures"] += 1
        if proof["status"] != "MISMATCH":
            proof["status"] = "PENDING" if graph["status"] == "PENDING" else "MISMATCH"
    _atomic_json(state, proof)
    return proof


def _unknown_readiness_metrics(checkpoint: Mapping[str, Any], chains: tuple[str, ...] = CHAINS) -> list[str]:
    blockers = []
    for section, field, reason in (
        ("durable_counts", "feature_snapshots_pending", "PENDING_EVIDENCE_UNMEASURABLE"),
        ("identity_audit", "duplicate_final_snapshots", "DUPLICATE_FINALS_UNMEASURABLE"),
        ("identity_audit", "failures", "IDENTITY_CONTINUITY_UNMEASURABLE"),
        ("temporal_audit", "violations", "TEMPORAL_INTEGRITY_UNMEASURABLE"),
        ("outcomes", "observations", "PROSPECTIVE_OUTCOMES_UNMEASURABLE"),
        ("durable_counts", "market_fused_snapshots", "MARKET_EVIDENCE_UNMEASURABLE"),
        ("durable_counts", "feature_snapshots_final", "FINAL_EVIDENCE_UNMEASURABLE"),
    ):
        values = checkpoint.get(section)
        if isinstance(values, Mapping) and values.get(field) == UNKNOWN:
            blockers.append(reason)
    runtime_queue = checkpoint.get("durable_counts", {}).get("runtime_queue")
    if runtime_queue is not None and (
        not isinstance(runtime_queue, Mapping) or any(
            runtime_queue_readiness_blocker_v1(runtime_queue.get(chain, UNKNOWN))
            == "RUNTIME_LOAD_REJECTIONS_UNMEASURABLE" for chain in chains
        )
    ):
        blockers.append("RUNTIME_LOAD_REJECTIONS_UNMEASURABLE")
    return blockers


def _readiness_blockers(report: Any) -> list[str]:
    rows = report.get("blockers") if isinstance(report, Mapping) else None
    return [row for row in rows if isinstance(row, str)] if isinstance(rows, list) else []


def _checkpoint_readiness_blockers(checkpoint: Mapping[str, Any], chains: tuple[str, ...] = CHAINS) -> list[str]:
    blockers = _readiness_blockers(checkpoint.get("readiness")) + _unknown_readiness_metrics(checkpoint, chains)
    if checkpoint.get("sqlite_integrity_failures"):
        blockers.append("SQLITE_INTEGRITY_FAILED")
    if checkpoint.get("sqlite_integrity_status") == "PENDING":
        blockers.append("SQLITE_INTEGRITY_PENDING")
    return blockers


def _runtime_blocking_readiness(durable_counts: Mapping[str, Any]) -> list[str]:
    blockers = set()
    for value in durable_counts.get("runtime_blocking", {}).values():
        if value == UNKNOWN:
            blockers.add("RUNTIME_BLOCKING_WORK_UNMEASURABLE")
            continue
        if value["failed_by_code"]:
            blockers.add("RUNTIME_BLOCKING_FAILURES_PRESENT")
        if value["ledger_pending"]:
            blockers.add("RUNTIME_PREPARED_LEDGER_EFFECTS_PRESENT")
    return sorted(blockers)


def _originals_rejection_visible(paths: CampaignPathsV1, lifecycle) -> bool:
    if ((paths.root / ORIGINALS_REJECTION_MARKER).exists()
            or ORIGINALS_REJECTED in (lifecycle.get("reason_codes") or ())):
        return True
    if lifecycle.get("state") not in {"CLOSED", "FAILED"}:
        return False
    # Logs are outside the close manifest. Read the campaign's final report
    # even when the last checkpoint predates the alert or the marker is gone.
    try:
        report = _optional_json(paths.root / "reports/final-report.json")
    except RecursionError:
        return False
    return (isinstance(report, Mapping) and report.get("campaign_id") == paths.campaign_id
            and report.get("schema_version") == "m3m3-prospective-calibration-final-report/v1"
            and isinstance(report.get("originals_blockers"), list)
            and ORIGINALS_REJECTED in report["originals_blockers"])


def _readiness_evidence(paths: CampaignPathsV1, checkpoint, lifecycle, chains, *,
                        fields, contract) -> tuple[list[str], list[str]]:
    """Read bounded checkpoint and lifecycle evidence, including terminal reports."""
    blockers = _checkpoint_readiness_blockers(checkpoint or {}, chains)
    reasons = []
    if checkpoint is None and paths.checkpoint_latest.exists():
        reasons.append("CHECKPOINT_INVALID")
    checkpoint_id = lifecycle.get("last_checkpoint_id")
    if checkpoint_id and (not checkpoint or checkpoint["checkpoint_id"] != checkpoint_id):
        archived = _load_checkpoint_reference(paths, checkpoint_id)
        if not archived and lifecycle.get("state") == "RUNNING":
            reasons.append("LIFECYCLE_CHECKPOINT_MISSING")
        elif archived and (not checkpoint or archived.get("publication_seq", 0) >= checkpoint.get("publication_seq", 0)):
            blockers.extend(_checkpoint_readiness_blockers(archived, chains))

    state = lifecycle.get("state")
    if state in {"STARTING", "RUNNING", "DEGRADED", "STOPPING"} and (
        (paths.root / REFERENCE_FAILURE_MARKER).exists() or REFERENCE_WORKER_FAILED in (lifecycle.get("reason_codes") or ())
    ):
        blockers.append(REFERENCE_WORKER_FAILED)
        reasons.append(REFERENCE_WORKER_FAILED)
    if ("market_originals_version" in (contract.get("policy") or {})
            and _originals_rejection_visible(paths, lifecycle)):
        blockers.append(ORIGINALS_REJECTED)
        reasons.append(ORIGINALS_REJECTED)
    if fields:
        blockers = [b for b in blockers if b != certification.PENDING]
        if blocker := certification.readiness_blocker(fields):
            blockers.append(blocker)
    if state == "CLOSED" and _closed_candidate_register_incomplete(paths):
        blockers.append(REGISTER_INCOMPLETE)
    if state in {"STOPPING", "FAILED"}:
        try:
            cleanup = _optional_json(paths.root / "reports/final-cleanup.json")
        except RecursionError:
            cleanup = None
        terminal_reasons = (
            "FINAL_DRAIN_SQLITE_FAILED", "FINAL_SQLITE_INTEGRITY_FAILED", "FINAL_SQLITE_SIDECARS_REMAIN",
            _CHECKPOINT_SEQUENCE_UNAVAILABLE, _FINAL_PROCESS_UNKNOWN, _FINAL_PROCESS_ACTIVE,
        )
        terminal = set()
        if (isinstance(cleanup, Mapping) and cleanup.get("campaign_id") == paths.campaign_id
                and cleanup.get("schema_version") == "m3m3-prospective-calibration-cleanup/v2"
                and cleanup.get("reason") in terminal_reasons):
            terminal.add(cleanup["reason"])
        if state == "FAILED":
            reason = lifecycle.get("error")
            if reason in terminal_reasons:
                terminal.add(reason)
            if not terminal:
                terminal.add("CAMPAIGN_FAILED")
        blockers.extend(terminal)
    return blockers, reasons


def _closed_candidate_register_incomplete(paths: CampaignPathsV1) -> bool:
    contract = _optional_json(paths.contract) or {}
    policy = contract.get("policy") or {}
    return (policy.get("candidate_register") is True
            and not candidate_register_usable(paths.root))


def _checkpoint_readiness(paths: CampaignPathsV1):
    """Read bounded campaign evidence without repairing or publishing history."""
    try:
        chains = paths.chains
    except (OSError, ValueError, RecursionError):
        return ["CAMPAIGN_CHAIN_SCOPE_UNVERIFIABLE"], {}
    try:
        lifecycle = _optional_json(paths.lifecycle) or {}
    except RecursionError:
        lifecycle = {}
    checkpoint = _load_checkpoint(paths, paths.checkpoint_latest)
    contract = _optional_json(paths.contract) or {}
    fields = certification.status_fields(paths.root, contract, lifecycle, chains)
    blockers, reasons = _readiness_evidence(paths, checkpoint, lifecycle, chains, fields=fields, contract=contract)
    return sorted(set(blockers + reasons)), fields


def campaign_checkpoint_readiness_blockers_v1(paths: CampaignPathsV1) -> list[str]:
    return _checkpoint_readiness(paths)[0]


def campaign_readiness_report_v1(paths: CampaignPathsV1, *, report_root: Path | None = None) -> dict[str, Any] | None:
    """Overlay current proof checks on the historical readiness file, without writing."""
    blockers, fields = _checkpoint_readiness(paths)
    try:
        report = _optional_json((report_root or paths.readiness_root) / "campaign-readiness.json")
    except RecursionError:
        report = None
    if not isinstance(report, dict):
        report = None
    if not blockers and not fields:
        return report
    blockers = sorted({*blockers, *_readiness_blockers(report)})
    result = {**(report or {}), **fields}
    if blockers:
        result.update(verdict="NOT_READY", blockers=blockers, blocker_count=len(blockers))
    return result


def _block_campaign_readiness(paths: CampaignPathsV1, reason: str) -> None:
    target = paths.readiness_root / "campaign-readiness.json"
    report = _optional_json(target) or {}
    blockers = sorted({*_readiness_blockers(report), reason})
    report.pop("report_digest", None)
    report.update(
        schema_version="m3m3-prospective-calibration-readiness/v1", campaign_id=paths.campaign_id,
        generated_at_utc=utc_now(), verdict="NOT_READY", blockers=blockers, blocker_count=len(blockers),
    )
    report["report_digest"] = canonical_digest(report)
    _atomic_json(target, report)


def _campaign_readiness_summary(paths: CampaignPathsV1, checkpoint: Mapping[str, Any], *,
                                originals_blocked: bool = False) -> dict[str, Any]:
    blockers = _unknown_readiness_metrics(checkpoint, paths.chains)
    if (paths.root / REFERENCE_FAILURE_MARKER).exists():
        blockers.append(REFERENCE_WORKER_FAILED)
    contract = _optional_json(paths.contract) or {}
    policy = contract.get("policy") or {}
    lifecycle = _optional_json(paths.lifecycle) or {}
    if "market_originals_version" in policy and (originals_blocked or _originals_rejection_visible(paths, lifecycle)):
        blockers.append(ORIGINALS_REJECTED)
    fields = {}
    if policy.get("close_certification"):
        fields = certification.status_fields(paths.root, contract, lifecycle, paths.chains)
        if blocker := certification.readiness_blocker(fields):
            blockers.append(blocker)
    durable = checkpoint["durable_counts"]
    blockers.extend(_runtime_blocking_readiness(durable))
    blockers.extend(
        reason for metrics in durable.get("runtime_queue", {}).values()
        if (reason := runtime_queue_readiness_blocker_v1(metrics)) is not None
    )
    prospective_entries = checkpoint["corpora"]["prospective-v1"]["ledger_entries"]
    if prospective_entries == 0:
        blockers.append("NO_PROSPECTIVE_DECISIONS")
    elif prospective_entries == UNKNOWN:
        blockers.append("PROSPECTIVE_DECISIONS_UNMEASURABLE")
    if checkpoint["outcomes"]["observations"] == 0:
        blockers.append("NO_MATURED_PROSPECTIVE_OUTCOMES")
    if checkpoint["temporal_audit"]["violations"] not in (0, UNKNOWN):
        blockers.append("TEMPORAL_INTEGRITY_VIOLATION")
    if checkpoint.get("sqlite_integrity_failures"):
        blockers.append("SQLITE_INTEGRITY_FAILED")
    if checkpoint["identity_audit"].get("failures") not in (None, 0, UNKNOWN):
        blockers.append("IDENTITY_CONTINUITY_MISMATCH")
    if checkpoint.get("sqlite_integrity_status") == "PENDING":
        blockers.append("SQLITE_INTEGRITY_PENDING")
    coverage = checkpoint["component_coverage"]
    for component in ("activity", "security"):
        if not sum(coverage.get(component, {}).get(state, 0) for state in ("AVAILABLE", "PARTIAL")):
            blockers.append(f"{component.upper()}_COVERAGE_LOW")
    value = {
        "schema_version": "m3m3-prospective-calibration-readiness/v1",
        "campaign_id": paths.campaign_id,
        "generated_at_utc": checkpoint["recorded_at_utc"],
        **fields,
        "verdict": "NOT_READY" if blockers else "READY_FOR_REASSESSMENT",
        "blockers": sorted(set(blockers)),
        "blocker_count": len(set(blockers)),
        "corpus": checkpoint["corpora"],
        "durable_counts": durable,
        "feature_coverage": coverage,
        "signal_health": checkpoint["signal_health"],
        "outcome_health": checkpoint["outcomes"],
        "temporal_audit": checkpoint["temporal_audit"],
    }
    value["report_digest"] = canonical_digest(value)
    paths.readiness_root.mkdir(parents=True, exist_ok=True)
    _atomic_json(paths.readiness_root / "campaign-readiness.json", value)
    return value


def _timed(profiler: Any, name: str, function: Any, *args: Any, **kwargs: Any) -> Any:
    """Run a function inside a profiler stage."""
    with profiler.stage(name):
        return function(*args, **kwargs)


def _capture_worker_alive(worker: Any) -> bool:
    check = getattr(worker, "is_thread_alive", None)
    return bool(check()) if callable(check) else False


def _capture_worker_abandoned_or_failed(worker: Any) -> bool:
    abandoned = getattr(worker, "abandoned", False)
    if callable(abandoned):
        abandoned = abandoned()
    return bool(abandoned) or getattr(worker, "state", None) == "FAILED"


def _close_startup_transient(error: BaseException) -> bool:
    cause = error.__cause__ if isinstance(error, CaptureWorkerFailedV1) else error
    if isinstance(cause, sqlite3.OperationalError):
        return getattr(cause, "sqlite_errorcode", 0) & 0xff in {sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED}
    return isinstance(cause, TimeoutError)


def _retryable_close_error(error: BaseException) -> bool:
    return (_close_startup_transient(error)
            or isinstance(error, RuntimeError) and str(error) == "FINAL_DRAIN_CYCLE_LIMIT")


def _require_zero_drain_proof(proof: Mapping[str, Any], chains: tuple[str, ...] = CHAINS) -> None:
    components = proof["blocking_by_component"]
    capture = proof["capture"]
    if (set(components) != {
        "identity", "runtime_pending", "runtime_failed", "ledger_pending",
        "capture_undiscovered", "capture_due", "capture_failed",
    } or any(value != 0 for value in components.values())
            or set(capture) != set(chains)
            or any(row[key] != 0 for row in capture.values() for key in ("undiscovered", "due", "failed"))):
        raise ValueError("CLOSE_STOP_SEAL_BLOCKING_WORK")


def _profile_wal_files(paths: CampaignPathsV1) -> dict[str, Path]:
    """Labelled campaign databases whose ``-wal`` size the profile ``stat``s."""
    files: dict[str, Path] = {
        "market": paths.market_db,
        "feature": paths.feature_root / "feature-evidence.sqlite3",
        "source_history": paths.feature_root / "source-history.sqlite3",
        "developer_memory": paths.developer_memory_db,
    }
    for chain in paths.chains:
        files[f"{chain}.intake_state"] = paths.intake_root(chain) / "bridge-state.sqlite3"
        files[f"{chain}.intake_history"] = paths.intake_root(chain) / "source-history.sqlite3"
        files[f"{chain}.runtime"] = paths.runtime_root(chain) / "state/runtime.sqlite3"
        files[f"{chain}.ledger"] = paths.runtime_root(chain) / "ledger/shadow-decisions.sqlite3"
        files[f"{chain}.capture"] = paths.prospective_root(chain) / "capture-state.sqlite3"
        files[f"{chain}.outcomes"] = paths.prospective_root(chain) / "outcomes/state/outcomes.sqlite3"
    return files


# Observation-only stall heuristic for the cycle profile.  It is not a contract
# value and not a warning code: a bridge publication frontier whose producer
# closed more than this long ago while the intake still has a backlog is
# flagged ``frontier_stalled`` in cycle-profile.jsonl and nowhere else.
FRONTIER_STALL_THRESHOLD_SECONDS = 1800.0


def _frontier_view_v1(
    bridge: Any, *, backlog: Any, now_utc: str | None,
) -> dict[str, Any]:
    """Frontier generation/age of one bridge from its O(1) singleton row.

    Never raises: any failure yields ``{"frontier_error": True}``.  ``now_utc``
    is the cycle boundary (the same clock the bridge closes frontiers with).
    """
    try:
        meta = bridge.state.publication_frontier_meta()
        view: dict[str, Any] = {
            "frontier_generation": None, "frontier_closed_through_utc": None,
            "frontier_producer_closed_at_utc": None, "frontier_age_seconds": None,
            "frontier_stalled": False,
        }
        if meta is None:
            return view
        view["frontier_generation"] = meta.get("generation")
        view["frontier_closed_through_utc"] = meta.get("closed_through_utc")
        closed_at = meta.get("producer_closed_at_utc")
        view["frontier_producer_closed_at_utc"] = closed_at
        if closed_at and now_utc:
            age = round((parse_utc(now_utc) - parse_utc(closed_at)).total_seconds(), 3)
            view["frontier_age_seconds"] = age
            view["frontier_stalled"] = bool(
                age > FRONTIER_STALL_THRESHOLD_SECONDS
                and isinstance(backlog, int) and not isinstance(backlog, bool)
                and backlog > 0
            )
        return view
    except Exception:  # noqa: BLE001 - observation must never matter
        return {"frontier_error": True}


def _pick(source: Any, keys: tuple[str, ...]) -> dict[str, Any]:
    if not isinstance(source, Mapping):
        return {}
    return {key: source[key] for key in keys if key in source}


def build_checkpoint_v1(
    paths: CampaignPathsV1, *, started_at_utc: str, profiler: Any = None,
    full_audit: bool = False, signal_health_tail: _SignalHealthTail | None = None,
    capture_cycles: Mapping[str, Any] | None = None,
    check_evidence_budget=None, market_through=None, close_integrity=None, live_integrity=None,
    originals_blocked: bool = False,
) -> dict[str, Any]:
    # The manager already owns the campaign writer guard. This guard also
    # serializes direct calls to the public checkpoint builder.
    with ProspectiveCampaignWriterGuardV1(paths.checkpoint_index):
        return _build_checkpoint_v1(
            paths, started_at_utc=started_at_utc, profiler=profiler,
            full_audit=full_audit, signal_health_tail=signal_health_tail, capture_cycles=capture_cycles,
            check_evidence_budget=check_evidence_budget, market_through=market_through,
            close_integrity=close_integrity, live_integrity=live_integrity,
            originals_blocked=originals_blocked,
        )


def _build_checkpoint_v1(
    paths: CampaignPathsV1, *, started_at_utc: str, profiler: Any,
    full_audit: bool, signal_health_tail: _SignalHealthTail | None,
    capture_cycles: Mapping[str, Any] | None,
    check_evidence_budget=None, market_through=None, close_integrity=None, live_integrity=None,
    originals_blocked: bool = False,
) -> dict[str, Any]:
    profiler = profiler or NULL_PROFILER
    with profiler.stage("checkpoint.history_recovery"):
        history = _CheckpointHistory(paths)
    if history.sequence_unavailable:
        _block_campaign_readiness(paths, _CHECKPOINT_SEQUENCE_UNAVAILABLE)
        raise RuntimeError(_CHECKPOINT_SEQUENCE_UNAVAILABLE)
    latest = history.predecessor
    publication_seq = history.high_water + 1
    contract = _optional_json(paths.contract) or {}
    chains = paths.chains
    strict_evidence = evidence_provenance_version_v1(contract) is not None
    integrity_stores, full_check, slot, next_slot = _checkpoint_integrity_plan(
        paths, full_audit, latest, strict_evidence=strict_evidence,
    )
    read_errors: dict[str, str] = {}

    def record_read_error(path: Path, error: Exception) -> None:
        try:
            path = path.resolve()
        except (OSError, RuntimeError):
            pass
        read_errors[path.as_posix()] = type(error).__name__

    def read(reader, path, *args, unavailable=UNKNOWN, **kwargs):
        _checkpoint_time_left()
        try:
            return reader(path, *args, strict=True, **kwargs)
        except (OSError, sqlite3.Error) as error:
            _checkpoint_time_left()
            record_read_error(path, error)
            return unavailable

    def timed_read(stage, reader, path, *args, unavailable=UNKNOWN, **kwargs):
        return _timed(profiler, stage, read, reader, path, *args, unavailable=unavailable, **kwargs)

    now = utc_now()
    if history.recorded_at is not None:
        previous_time = history.recorded_at
        if parse_utc(now) <= previous_time:
            now = canonical_utc((previous_time + timedelta(microseconds=1)).isoformat())
    feature_db = paths.feature_root / "feature-evidence.sqlite3"
    market_count = read(_table_count, paths.market_db, "fused_v1_snapshots")
    final_snapshots = read(_table_count, feature_db, "feature_evidence_snapshot_v1", "WHERE availability<>'PENDING'")
    pending_snapshots = timed_read(
        "checkpoint.unresolved_pending",
        _unresolved_pending_snapshots, feature_db, full_audit,
    )
    ledger_counts = {
        chain: read(_table_count, paths.runtime_root(chain) / "ledger/shadow-decisions.sqlite3", "shadow_decision_ledger_v1")
        for chain in chains
    }
    checkpoint_seed = {
        "campaign_id": paths.campaign_id,
        "recorded_at_utc": now,
        "market": market_count,
        "snapshots": final_snapshots,
        "ledger": ledger_counts,
    }
    frozen_policy = contract.get("policy", {})
    queue_limit = frozen_policy.get("max_runtime_queued_triggers")
    runtime_queue = None
    if queue_limit is not None:
        runtime_queue = {
            chain: read(_runtime_queue_metrics, paths.runtime_root(chain) / "state/runtime.sqlite3",
                        chain, queue_limit)
            for chain in chains
        }
        checkpoint_seed["runtime_queue"] = runtime_queue
    expired_counts = None
    if frozen_policy.get("signal_validity_seconds") is not None:
        expired_counts = {
            chain: read(_table_count, paths.runtime_root(chain) / "state/runtime.sqlite3",
                        "shadow_decision_runtime_item_v1", "WHERE state='EXPIRED'")
            for chain in chains
        }
        checkpoint_seed["expired"] = expired_counts
    runtime_blocking = {}
    for chain in chains:
        runtime_db = paths.runtime_root(chain) / "state/runtime.sqlite3"
        if runtime_db.is_file() or _store_identity(runtime_db.as_posix()) in history.stores_seen:
            runtime_blocking[chain] = read(_runtime_blocking_work, runtime_db)
    checkpoint_id = f"{publication_seq:020d}-{canonical_digest(checkpoint_seed)[:43]}"
    elapsed = max(1.0, (parse_utc(now) - parse_utc(started_at_utc)).total_seconds())
    # Every root the campaign writes counts, including per-chain runtime and
    # prospective (dataset build) roots; omitting them hid ~60 GB in 4.5h.
    store_files: set[str] = set()
    with profiler.stage("checkpoint.directory_bytes"):
        root_bytes = history.archive_bytes + _directory_bytes(paths.root, skip=paths.checkpoint_dir, stores=store_files)
        root_bytes += sum(_directory_bytes(root, stores=store_files) for root in paths.data_roots())
    disk = shutil.disk_usage(paths.repository_root)
    temporal = timed_read(
        "checkpoint.temporal_audit", _temporal_audit, feature_db,
        unavailable={"status": UNKNOWN, "violations": UNKNOWN},
        **({"tail": live_integrity.temporal_audit} if live_integrity is not None and not full_audit else {}),
    )
    if not frozen_policy.get("close_certification") and temporal.get("status") in {"COMPLETE", "INCOMPLETE"}:
        # Legacy checkpoints omit the new scan status. Preserve existing UNKNOWN diagnostics.
        temporal = {key: value for key, value in temporal.items() if key != "status"}
    if strict_evidence:
        identity = _timed(
            profiler, "checkpoint.identity_audit", _strict_identity_checkpoint, paths,
            check_budget=check_evidence_budget, market_through=market_through,
        )
    else:
        deadline = _live_checkpoint_deadline.get()
        identity = _timed(
            profiler, "checkpoint.identity_audit", _identity_audit, paths, on_read_error=record_read_error,
            should_yield=None if deadline is None else lambda: time.monotonic() >= deadline,
        )
    ledger_duplicates = [
        read(_duplicate_count, paths.runtime_root(chain) / "ledger/shadow-decisions.sqlite3", "evaluation_id")
        for chain in chains
    ]
    signal_health = _signal_health if full_audit or signal_health_tail is None else signal_health_tail.refresh
    checkpoint = {
        "schema_version": CHECKPOINT_SCHEMA,
        "campaign_id": paths.campaign_id,
        "checkpoint_id": checkpoint_id,
        "publication_seq": publication_seq,
        "recorded_at_utc": now,
        "durable_counts": {
            "market_fused_snapshots": market_count,
            "feature_snapshots_final": final_snapshots,
            "feature_snapshots_pending": pending_snapshots,
            "ledger_entries": ledger_counts,
            **({"expired_evaluations": expired_counts} if expired_counts is not None else {}),
            **({"runtime_queue": runtime_queue} if runtime_queue is not None else {}),
            **({"runtime_blocking": runtime_blocking} if runtime_blocking else {}),
        },
        "component_coverage": timed_read(
            "checkpoint.component_coverage", _component_coverage, feature_db, unavailable={"status": UNKNOWN},
        ),
        "provider_health": timed_read(
            "checkpoint.provider_health", _latest_provider_health, feature_db, unavailable={"status": UNKNOWN},
        ),
        "signal_health": _timed(
            profiler, "checkpoint.signal_health", signal_health,
            (paths.runtime_root(chain) for chain in chains), on_read_error=record_read_error,
        ),
        "outcomes": _timed(profiler, "checkpoint.outcome_health", _outcome_health, paths, on_read_error=record_read_error),
        "temporal_audit": temporal,
        "identity_audit": {
            "duplicate_final_snapshots": read(_duplicate_final_snapshots, feature_db),
            "ledger_evaluation_duplicates": UNKNOWN if UNKNOWN in ledger_duplicates else sum(ledger_duplicates),
            **identity,
        },
        "market_health": timed_read(
            "checkpoint.market_health", _market_health, paths.market_db, unavailable={"status": UNKNOWN},
            **({"tail": live_integrity.market_health} if live_integrity is not None and not full_audit else {}),
        ),
        "resource_health": {
            "campaign_bytes": root_bytes,
            "growth_bytes_per_hour": root_bytes / elapsed * 3600.0,
            "forecast_30d_bytes": root_bytes / elapsed * DEFAULT_DURATION_SECONDS,
            "disk_free_bytes": disk.free,
            "disk_total_bytes": disk.total,
        },
        "chain_reports": {
            chain: {
                "intake_triggers": read(_table_count, paths.intake_root(chain) / "bridge-state.sqlite3", "decision_intake_trigger_v1"),
                "ledger_entries": ledger_counts[chain],
                **({"expired_evaluations": expired_counts[chain]} if expired_counts is not None else {}),
                **({"runtime_queue": runtime_queue[chain]} if runtime_queue is not None else {}),
                "dataset_latest": _optional_json(paths.prospective_root(chain) / "calibration-datasets/latest.json"),
            }
            for chain in chains
        },
        "corpora": {
            "historical": {"status": "EXTERNAL_IMMUTABLE_BASELINE"},
            "prospective-v1": {
                "status": "ACTIVE",
                "ledger_entries": UNKNOWN if UNKNOWN in ledger_counts.values() else sum(ledger_counts.values()),
            },
            "combined-eligible": {"status": "NOT_BUILT_DURING_CAPTURE", "unsafe_rows_excluded": True},
        },
        "safety": {
            "shadow_only": True, "execution_enabled": False, "signer_present": False,
            "private_key_present": False, "swap_enabled": False, "orders_enabled": False,
            "live_money_possible": False,
        },
    }
    for chain, capture in (capture_cycles or {}).items():
        if capture and "capture_limits" in capture:
            checkpoint["chain_reports"][chain]["last_capture_cycle"] = _pick(
                capture, ("cycle", "recorded_at_utc", "cursor_sequence", "capture_limits",
                          "late_outcomes_requeued_this_cycle"),
            )
    integrity_pending = False
    with profiler.stage("checkpoint.sqlite_integrity"):
        if live_integrity is not None and not full_audit:
            scanned = live_integrity.poll(integrity_stores, full_check, slot)
            if scanned is None:
                integrity, integrity_pending, next_slot = {}, True, slot
            else:
                checkpoint["sqlite_integrity_scan_started_at_utc"], integrity = scanned
        elif close_integrity is None:
            integrity = _sqlite_integrity(integrity_stores, full_check)
        else:
            if not full_audit:
                raise ValueError("CLOSE_SQLITE_REQUIRES_FULL_AUDIT")
            integrity, checkpoint["sqlite_integrity_barrier_wall_seconds"] = close_integrity()
            integrity = {path.as_posix(): row for path, row in integrity.items()}
    checkpoint["sqlite_integrity_elapsed_seconds"] = {
        path: row.pop("elapsed_seconds") for path, row in integrity.items() if "elapsed_seconds" in row
    }
    checkpoint["sqlite_integrity"] = integrity
    checkpoint["sqlite_integrity_rotation_next"] = next_slot
    sweep_length = 2 * len(_checkpoint_stores(paths, strict_evidence=strict_evidence))
    previous_remaining = latest.get("sqlite_integrity_full_sweep_checkpoints_remaining", sweep_length - (slot or 0))
    if type(previous_remaining) is not int or not 0 <= previous_remaining <= sweep_length:
        previous_remaining = sweep_length
    checkpoint["sqlite_integrity_full_sweep_checkpoints_remaining"] = (
        0 if full_audit else max(0, previous_remaining - (not integrity_pending))
    )
    _checkpoint_integrity_history(
        checkpoint, latest, integrity, full_check=full_check, full_audit=full_audit, read_errors=read_errors,
        superseded_failures=live_integrity.superseded_failures if live_integrity is not None else (),
    )
    if integrity_pending and not checkpoint["sqlite_integrity_failures"]:
        checkpoint["sqlite_integrity_status"] = "PENDING"
    _merge_seen(history.stores_seen, dict.fromkeys(
        store_files | _checkpoint_store_evidence(paths, checkpoint), publication_seq,
    ))
    checkpoint["stores_seen"] = history.stores_seen
    if history.legacy_head_digest:
        checkpoint["legacy_head_digest"] = history.legacy_head_digest
        failures = checkpoint["sqlite_integrity_failures"]
        if full_audit and failures and all(row.get("last_error") == _CHECKPOINT_HISTORY_MIXED for row in failures):
            verified_stores = {
                _store_identity(path) for path, row in integrity.items()
                if (row.get("quick_check"), row.get("integrity_check")) == ("ok", "ok")
            }
            if verified_stores >= history.stores_seen.keys() and not _unknown_readiness_metrics(checkpoint, chains):
                checkpoint["sqlite_integrity_clearances"].extend(
                    {**row, "cleared_checkpoint_id": checkpoint_id} for row in failures
                )
                failures.clear()
                checkpoint["sqlite_integrity_status"] = "COMPLETE"
    checkpoint["readiness"] = _timed(
        profiler, "checkpoint.readiness", _campaign_readiness_summary, paths, checkpoint,
        **({"originals_blocked": True} if originals_blocked else {}),
    )
    checkpoint["checkpoint_digest"] = canonical_digest(checkpoint)
    _checkpoint_time_left()
    history.publish(checkpoint)
    if live_integrity is not None:
        live_integrity.superseded_failures.clear()
    if live_integrity is not None and not full_audit and not integrity_pending:
        stores, full, ordinal, _ = _checkpoint_integrity_plan(paths, False, checkpoint, strict_evidence=strict_evidence)
        live_integrity.schedule((tuple(stores), full, ordinal))
    return checkpoint


def _duplicate_count(path: Path, column: str, *, strict: bool = False) -> int:
    if not path.is_file():
        return 0
    try:
        with closing(_readonly(path)) as connection:
            return int(connection.execute(
                f"SELECT COALESCE(SUM(count-1),0) FROM (SELECT COUNT(*) count FROM shadow_decision_ledger_v1 GROUP BY {column} HAVING COUNT(*)>1)"
            ).fetchone()[0])
    except sqlite3.Error:
        if strict:
            raise
        return 0


def _duplicate_final_snapshots(path: Path, *, strict: bool = False) -> int | str:
    """Surplus final rows per acquisition/component, or ``"UNKNOWN"``.

    This is a blocking close criterion, so a missing database or a read error
    must never look like "no duplicates": it returns UNKNOWN and the close
    fails closed (``DUPLICATE_FINALS_UNMEASURABLE``).
    """
    if not path.is_file():
        return UNKNOWN
    try:
        with closing(_readonly(path)) as connection:
            return int(connection.execute(
                """SELECT COALESCE(SUM(count-1),0) FROM (
                       SELECT COUNT(*) count FROM feature_evidence_snapshot_v1
                        WHERE availability<>'PENDING'
                        GROUP BY acquisition_id,component_name HAVING COUNT(*)>1)"""
            ).fetchone()[0])
    except sqlite3.Error:
        if strict:
            raise
        return UNKNOWN


def _unresolved_pending_snapshots(path: Path, full_audit: bool = True, *, strict: bool = False) -> int | str:
    """PENDING placeholders with no final row, or ``"UNKNOWN"``.

    This is a blocking close criterion, so a missing database or a read error
    must never look like "nothing pending": it returns UNKNOWN and the close
    fails closed (``PENDING_EVIDENCE_UNMEASURABLE``).
    """
    if not path.is_file():
        return UNKNOWN
    try:
        with closing(_readonly(path)) as connection:
            count = unresolved_pending_count_v1(connection, full_audit=full_audit)
            return UNKNOWN if count is None else count
    except sqlite3.Error:
        if strict:
            raise
        return UNKNOWN


def _optional_json(path: Path) -> Any:
    try:
        return _read_json(path)
    except (OSError, ValueError, json.JSONDecodeError):
        return None


def _replay_sqlite_summary(root: Path) -> dict[str, Any]:
    """Capture read-only SQLite diagnostics for a failed replay attempt."""
    rows: dict[str, Any] = {}
    for database in sorted(root.rglob("*.sqlite3")) if root.exists() else ():
        try:
            with closing(_readonly(database)) as connection:
                rows[str(database)] = {
                    "quick_check": connection.execute("PRAGMA quick_check").fetchone()[0],
                    "integrity_check": connection.execute("PRAGMA integrity_check").fetchone()[0],
                    "in_transaction": bool(connection.in_transaction),
                    "wal_present": Path(f"{database}-wal").exists(),
                    "shm_present": Path(f"{database}-shm").exists(),
                }
        except sqlite3.Error as error:
            rows[str(database)] = {"error": f"{type(error).__name__}:{error}"}
    return rows


@dataclass(frozen=True)
class _SealedIntakeV1:
    paths: DurableDecisionIntakeBridgePathsV1


class ProspectiveCalibrationCampaignV1:
    chains = CHAINS

    def __init__(
        self, paths: CampaignPathsV1, policy: CampaignPolicyV1 | None = None, *,
        watch_provider: AdmittedWatchProviderV1 | None = None,
    ) -> None:
        self.paths = paths
        self.contract = _read_campaign_contract(paths.contract)
        self.strict_evidence = evidence_provenance_version_v1(self.contract) is not None
        if self.strict_evidence and _git_head() != self.contract["code_head"]:
            raise ValueError("EVIDENCE_PROVENANCE_CODE_HEAD_MISMATCH")
        self.policy = _policy_from_contract(self.contract)
        self.chains = self.policy.chains
        self.admission_profiles = _campaign_admission(paths, self.contract, self.policy)
        if policy is not None and policy != self.policy:
            raise ValueError("CAMPAIGN_EFFECTIVE_POLICY_MISMATCH")
        self._watch_provider = watch_provider
        self.admitted_watch = None
        self.market_process: subprocess.Popen[str] | None = None
        self._market_launch_time: float | None = None
        self._redirected_market_identity: dict[str, Any] | None = None
        self._close_anchor: dict[str, Any] | None = None
        self._stop_seal: dict[str, Any] | None = None
        self._seal_on_drain = False
        self._closing_from_seal = False
        self._attached_market: psutil.Process | None = None
        self._attached_descendants: set[psutil.Process] = set()
        self._attached_market_stopped = False
        self.evidence_store: FeatureEvidenceStoreV1 | None = None
        self.source_store: SignalSourceHistoryStoreV1 | None = None
        self.developer_memory: DeveloperMemoryStoreV1 | None = None
        self.acquirer: LiveFeatureEvidenceAcquirerV1 | None = None
        self.bridges: dict[str, DurableDecisionIntakeBridgeV1 | _SealedIntakeV1] = {}
        self.history_readers: dict[str, SignalSourceHistoryReaderV1] = {}
        self.runtimes: dict[str, ShadowDecisionRuntimeV1] = {}
        self.capture_workers: dict[str, CaptureWorkerV1] = {}
        self._last_checkpoint_reasons: list[str] = []
        self._pipeline_closed = False
        self._last_pipeline_boundary: datetime | None = None
        self._fused_loader: IncrementalFusedCandidateLoaderV1 | None = None
        self._checkpoint_signal_health = _SignalHealthTail()
        self._live_integrity = _LiveIntegrityRotation() if self.policy.bounded_live_checkpoints else None
        self._rolling_proof_heads: dict[tuple[str, str], str] = {}
        # Observation-only cycle profile (reports/cycle-profile.jsonl).  Not a
        # policy field and not part of the contract digest; see
        # cycle_profile_v1 for the environment switches.
        self._cycle_profiler: Any = NULL_PROFILER
        try:
            if profiler_enabled_by_environment():
                self._cycle_profiler = CycleProfilerV1(
                    paths.root / "reports" / CYCLE_PROFILE_FILENAME,
                    max_bytes=max_bytes_from_environment(),
                    resource_sampler=resource_sampler_v1(
                        repository_root=paths.repository_root,
                        wal_files=_profile_wal_files(paths),
                    ),
                )
        except Exception:  # noqa: BLE001 - a profiler can never block a campaign
            self._cycle_profiler = NULL_PROFILER

    def _profiler(self) -> Any:
        return getattr(self, "_cycle_profiler", NULL_PROFILER)

    def _sanitise_process_environment(self) -> dict[str, str]:
        environment = dict(os.environ)
        for name in FORBIDDEN_ENVIRONMENT_KEYS:
            environment.pop(name, None)
            os.environ.pop(name, None)
        environment.pop(DEMO_API_KEY_ENV, None)
        environment["M3M3_EXECUTION_ENABLED"] = "0"
        environment["M3M3_SHADOW_ONLY"] = "1"
        if self.strict_evidence:
            environment[EVIDENCE_PROVENANCE_VERSION_ENV] = self.contract[EVIDENCE_PROVENANCE_KEY]
        else:
            environment.pop(EVIDENCE_PROVENANCE_VERSION_ENV, None)
        environment[COMPARISON_MINIMUM_FREE_DISK_ENV] = str(self.policy.minimum_free_disk_bytes)
        if self.policy.candidate_register:
            environment[REGISTER_ENV] = str(self.paths.root / REGISTER_FILENAME)
        else:
            environment.pop(REGISTER_ENV, None)
        if self.policy.capture_market_originals:
            environment[counters.LOG_ENV] = str(self.paths.root / "logs")
        else:
            environment.pop(counters.LOG_ENV, None)
        if self.policy.reference_enabled:
            environment[BUDGET_ENV] = str(self._gecko_budget_path())
        else:
            environment.pop(BUDGET_ENV, None)
        return environment

    def _gecko_budget_path(self) -> Path:
        return self.paths.root / "process/gecko-budget.sqlite3"

    def _market_config(self) -> CampaignConfig:
        return CampaignConfig(db_path=self.paths.market_db, gmgn_mode=self.policy.gmgn_mode, chains=self.chains)

    def _market_command(self) -> list[str]:
        return [
            sys.executable, "-m", "m3m3.campaign.shadow_v1", "run", "--db", str(self.paths.market_db),
            "--gmgn-mode", self.policy.gmgn_mode,
            *(["--chains", "solana"] if self.chains == SOLANA_ONLY else []),
        ]

    def _start_market(self) -> None:
        config = self._market_config()
        status = campaign_status(config)["supervisor"]
        if (status["state"] in {"RUNNING", "STOPPING"}
                or status.get("recorded_state") in {"RUNNING", "STOPPING"}):
            pid, created = status.get("pid"), status.get("process_create_time")
            if (status["state"] in {"RUNNING", "STOPPING"}
                    and type(pid) is int and pid > 0 and type(created) in (int, float)):
                try:
                    process = psutil.Process(pid)
                    if (process.create_time() == created and process.cmdline()[1:] == self._market_command()[1:]
                            and _same_process_running(process)):
                        try:
                            self._attached_descendants.update(process.children(recursive=True))
                        except psutil.Error as error:
                            if not process_disappeared(error, pid):
                                raise
                        self._attached_market = process
                except (psutil.Error, OSError):
                    pass  # The cleanup gate requires verified identity and exit.
            if self._attached_market is None:
                self._fail_market_quiescence(_FINAL_PROCESS_UNKNOWN, self._measure_orphan_processes())
            return
        log = self.paths.root / "logs/market-supervisor.log"
        log.parent.mkdir(parents=True, exist_ok=True)
        kwargs: dict[str, Any] = {
            "cwd": self.paths.repository_root,
            "env": self._sanitise_process_environment(),
            "stderr": subprocess.STDOUT,
            "text": True,
        }
        if os.name == "nt":
            kwargs["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP | subprocess.CREATE_NO_WINDOW
        with log.open("a", encoding="utf-8", newline="\n") as stream:
            self.market_process = subprocess.Popen(self._market_command(), stdout=stream, **kwargs)
        self._market_launch_time = _process_create_time(self.market_process.pid)

    def _wait_market_store(self, timeout_seconds: float = 120.0) -> None:
        started = time.monotonic()
        while time.monotonic() - started < timeout_seconds:
            if self.market_db_ready:
                if os.name == "nt":
                    self._remember_redirected_market_identity(self._market_config())
                return
            if self.market_process is not None and self.market_process.poll() is not None:
                raise RuntimeError(f"MARKET_SUPERVISOR_EXITED:{self.market_process.returncode}")
            time.sleep(1.0)
        raise TimeoutError("MARKET_STORE_NOT_READY")

    @property
    def market_db_ready(self) -> bool:
        if not self.paths.market_db.is_file():
            return False
        try:
            with closing(_readonly(self.paths.market_db)) as connection:
                return connection.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='fused_v1_snapshots'"
                ).fetchone() is not None
        except sqlite3.Error:
            return False

    def _open_pipeline(self) -> dict[str, Any]:
        self._pipeline_closed = False
        self._capture_workers_stopped = False
        if self.policy.reference_enabled and getattr(self, "reference_outcomes", None) is None:
            try:
                # Clear a previous manager's alert before starting the new thread.
                (self.paths.root / REFERENCE_FAILURE_MARKER).unlink(missing_ok=True)
                reference = self._reference_collector()
                reference.start()
                self.reference_outcomes = reference
            except Exception as exc:
                self._reference_start_error = f"{type(exc).__name__}:{exc}"
                self._record_reference_failure()
        # One incremental loader per opened pipeline, used by the thread that
        # runs the pipeline cycle.  It keeps no connection between calls.
        self._fused_loader = IncrementalFusedCandidateLoaderV1(self.paths.market_db)
        self.paths.feature_root.mkdir(parents=True, exist_ok=True)
        self.evidence_store = FeatureEvidenceStoreV1(self.paths.feature_root / "feature-evidence.sqlite3")
        self._open_admitted_watch()
        self.source_store = SignalSourceHistoryStoreV1(self.paths.feature_root / "source-history.sqlite3")
        self.developer_memory = DeveloperMemoryStoreV1(
            self.paths.developer_memory_db, created_at_utc=self.contract["created_at_utc"],
        )
        endpoint, self.rpc_endpoint_kind = solana_rpc_endpoint_v1()
        self._mint_supply_samples = SimpleQueue()
        rpc = SolanaTokenEvidenceClientV1(
            **({"endpoint": endpoint} if endpoint else {}),
            timeout_seconds=12.0,
            max_requests_per_minute=self.policy.rpc_max_requests_per_minute,
            cache_max_entries=512,
            wall_clock=utc_now,
            **({"mint_supply_observer": self._observe_mint_supply}
               if self.policy.candidate_register else {}),
        )
        self._curve_supply_rpc = rpc if self.policy.curve_supply_valuation else None
        key_present = bool(os.getenv("GMGN_API_KEY", "").strip())
        gmgn_enabled = self.policy.gmgn_mode != "disabled" and key_present
        if self.policy.gmgn_mode == "enabled" and not key_present:
            raise ValueError("GMGN_API_KEY_REQUIRED_FOR_ENABLED_MODE")
        gmgn = GMGNEvidenceProviderV1(
            enabled=True,
            max_requests_per_minute=self.policy.gmgn_max_requests_per_minute,
            min_interval_seconds=GMGN_ACQUISITION_MIN_INTERVAL_SECONDS,
            timeout_seconds=12.0,
            cooldown_seconds=60.0,
            cache_max_entries=128,
        ) if gmgn_enabled else None
        gate = CandidateAcquisitionGateV1(
            max_candidates_per_cycle=self.policy.max_candidates_per_cycle,
            max_tokens_queued=64,
            max_evidence_age_seconds=self.policy.max_evidence_age_seconds,
            applicable_chains=self.chains,
        )
        self.acquirer = LiveFeatureEvidenceAcquirerV1(
            evidence_store=self.evidence_store,
            source_history_store=self.source_store,
            solana_rpc=rpc,
            gmgn=gmgn,
            intelligence_db=self.paths.repository_root / "data/trenches.db",
            developer_memory=self.developer_memory,
            gate=gate,
            max_concurrency=self.policy.max_concurrency,
            gmgn_cycle_seconds=min(ACQUISITION_MAX_SECONDS, self.policy.cycle_interval_seconds / 3),
            cancelled=self.paths.stop_request.exists,
            minimum_free_disk_bytes=self.policy.minimum_free_disk_bytes,
            strict_evidence=self.strict_evidence,
        )
        self._open_intake_bridges()
        self._restore_pipeline_boundary()
        self._seal_on_drain = True
        return self._pipeline_cycle(open_missing=True, full_report=True)

    def _open_intake_bridges(self, *, recovering_close: bool = False) -> None:
        sources = DurableDecisionIntakeSourcePathsV1(
            fused_snapshots=self.paths.market_db,
            source_history=self.paths.feature_root / "source-history.sqlite3",
        )
        for chain in self.chains:
            admission = self.admission_profiles.get(chain)
            threshold = None if admission is None else admission.material_change_bps
            intake_policy = (
                DurableDecisionIntakePolicyV1(trigger_every_snapshot=True) if threshold is None
                else DurableDecisionIntakePolicyV1(market_material_change_bps=threshold)
            )
            bridge = DurableDecisionIntakeBridgeV1(
                root=self.paths.intake_root(chain), sources=sources,
                chain=chain, network="mainnet", policy=intake_policy,
                risk_seed=ShadowRiskSeedV1(), code_head=self.contract["code_head"],
                export_interval_seconds=INTAKE_EXPORT_INTERVAL_SECONDS,
                admission=admission,
                strict_evidence=self.strict_evidence,
                feature_db=self.paths.feature_root / "feature-evidence.sqlite3" if self.strict_evidence else None,
                allow_test_root=recovering_close,
                **({"supply_register": self.paths.root / REGISTER_FILENAME}
                   if chain == "solana" and getattr(self.policy, "curve_supply_valuation", False) else {}),
            )
            self.bridges[chain] = bridge
            if self.policy.close_certification and admission is not None and not recovering_close:
                bridge.state.enable_close_proof_indexes()

    def _assert_watch_provider(self) -> None:
        policy = self.policy.admitted_token_watch
        if policy is None:
            return
        if policy.provider == COINGECKO_DEMO_PROVIDER:
            if self.admission_profiles.keys() != set(self.chains):
                raise ValueError(_watch_profile_error(self.policy))
            if self._watch_provider is None:
                self._watch_provider = CoinGeckoDemoPriceProviderV1.from_local_settings(self.paths.repository_root)
            if self._watch_provider.provider_id != policy.provider:
                raise ValueError("ADMITTED_TOKEN_WATCH_COINGECKO_PROVIDER_MISMATCH")
        elif getattr(self._watch_provider, "provider_id", None) != policy.provider:
            raise ValueError("ADMITTED_TOKEN_WATCH_FIXTURE_PROVIDER_REQUIRED")

    def _open_admitted_watch(self, *, frozen: bool = False) -> None:
        policy = self.policy.admitted_token_watch
        if policy is None:
            return
        if not frozen:
            self._assert_watch_provider()
        self.admitted_watch = self.evidence_store.admitted_token_watch(
            {chain: self.paths.prospective_root(chain) / "capture-state.sqlite3" for chain in self.chains},
            policy=policy, provider=self._watch_provider, queue_limit=self.policy.max_scheduled_pending,
            frozen=frozen,
            clock=utc_now, acquisition_open=lambda: (
                parse_utc(utc_now()) < parse_utc(self.contract["deadline_utc"])
                and not self.paths.stop_request.exists() and not _has_close_intent(self.paths)
            ),
        )

    def _write_admitted_watch_report(self, *, freeze: bool = False) -> dict | None:
        watcher = getattr(self, "admitted_watch", None)
        if watcher is None:
            return None
        result = watcher.freeze() if freeze else watcher.cycle()
        result["capture_by_chain"] = {
            chain: _pick(worker.last_payload or {}, ("scheduler_backlog", "counts_by_state", "cursor_sequence"))
            for chain, worker in self.capture_workers.items()
        }
        _atomic_json(self.paths.admitted_watch_report, result)
        return result

    def _open_chain_runtime(self, chain: str) -> None:
        bridge = self.bridges[chain]
        reader = SignalSourceHistoryReaderV1(bridge.paths.history_db)
        runtime = ShadowDecisionRuntimeV1(
            root=self.paths.runtime_root(chain),
            config=self._runtime_config(chain, reader),
            trigger_source=_JsonlTriggerSourceV1(bridge.paths.trigger_jsonl),
            code_head=self.contract["code_head"],
        )
        self.history_readers[chain] = reader
        self.runtimes[chain] = runtime
        self._open_capture_worker(chain, periodic=True, timeout_seconds=CAPTURE_WORKER_START_TIMEOUT_SECONDS)

    def _open_capture_worker(self, chain: str, *, periodic: bool, timeout_seconds: float) -> None:
        def factory() -> ProspectiveEvidenceCaptureV1:
            # Called only inside the capture worker thread.
            return ProspectiveEvidenceCaptureV1(
                root=self.paths.prospective_root(chain),
                allow_test_root=self._closing_from_seal or getattr(self, "_recovering_close", False),
                config=ProspectiveCaptureConfigV1(
                    self.paths.runtime_root(chain), self.paths.market_db,
                    self.contract["code_head"],
                    self.policy.capture_policy,
                    require_source_immutability=False,
                    dataset_build_interval_seconds=self.policy.dataset_build_interval_seconds,
                    dataset_builds_enabled=self.policy.in_campaign_dataset_builds,
                    watch_price_db=(self.paths.feature_root / "feature-evidence.sqlite3"
                                    if self.policy.admitted_token_watch is not None else None),
                    strict_evidence=getattr(self, "strict_evidence", False),
                ),
            )
        worker = CaptureWorkerV1(
            chain, factory, interval_seconds=self.policy.cycle_interval_seconds if periodic else None,
            clock=utc_now,
        )
        self.capture_workers[chain] = worker
        worker.start(timeout_seconds=timeout_seconds)

    def _runtime_config(
        self, chain: str, reader: SignalSourceHistoryReaderV1,
    ) -> ShadowDecisionRuntimeConfigV1:
        """Build the single canonical runtime config for a chain-owned reader."""
        bridge = self.bridges[chain]
        return ShadowDecisionRuntimeConfigV1(
            SignalMaterializationRepositoriesV1(history=reader),
            _JsonRiskContextProviderV1(bridge.paths.risk_context_json),
            runtime_policy=_campaign_runtime_policy(self.policy),
            strict_evidence=getattr(self, "strict_evidence", False),
        )

    def _worker_owned_runtime_cycle(
        self, chain: str, *, boundary: str, ingest_source: bool,
    ) -> dict[str, Any]:
        """Open, use and close every SQLite resource in the worker thread."""
        bridge = self.bridges[chain]
        reader = SignalSourceHistoryReaderV1(bridge.paths.history_db)
        try:
            with ShadowDecisionRuntimeV1(
                root=self.paths.runtime_root(chain),
                config=self._runtime_config(chain, reader),
                trigger_source=_JsonlTriggerSourceV1(bridge.paths.trigger_jsonl),
                code_head=self.contract["code_head"],
            ) as runtime:
                return runtime.process_cycle(
                    now_utc=boundary, record_telemetry=False,
                    ingest_source=ingest_source,
                )
        finally:
            reader.close()

    def _serve_runtime_drain_session(
        self, chain: str, runtime: ShadowDecisionRuntimeV1, *, boundary: str,
        commands: Queue, results: Queue,
    ) -> None:
        """Serve bounded batches while the runtime stays thread-confined.

        The caller opens and closes ``runtime`` in this same worker thread.
        Keeping the session alive avoids reopening, reverifying and
        reconciling a complete long-run ledger for every 100-item batch.
        """
        owner_thread = threading.get_ident()
        abandoned = getattr(self, "_drain_abandoned", None)
        while True:
            command = commands.get()
            if command is None or (abandoned is not None and abandoned.is_set()):
                return
            iteration, ingest_source = command
            started = time.monotonic()
            try:
                deadline = getattr(self, "_drain_deadline", None)
                row = runtime.process_cycle(
                    now_utc=boundary, record_telemetry=False,
                    ingest_source=bool(ingest_source),
                    canonical_drain=bool(ingest_source),
                    **({"should_yield": lambda: (
                        abandoned.is_set() or time.monotonic() >= deadline
                    )} if deadline is not None else {}),
                )
                if row.get("deadline_reached"):
                    raise TimeoutError("FINAL_DRAIN_TIMEOUT")
            except BaseException as error:
                results.put({
                    "kind": "error", "chain": chain,
                    "iteration": int(iteration), "error": error,
                    "exception_type": type(error).__name__,
                    "message": str(error), "traceback": traceback.format_exc(),
                    "owner_thread": owner_thread,
                })
                raise
            duration = max(0.0, time.monotonic() - started)
            results.put({
                "kind": "cycle", "chain": chain,
                "iteration": int(iteration), "runtime": row,
                "owner_thread": owner_thread,
                "duration_seconds": duration,
            })

    def _worker_owned_runtime_session(
        self, chain: str, *, boundary: str, commands: Queue, results: Queue,
    ) -> None:
        """Own all chain SQLite resources for one complete drain session."""
        bridge = self.bridges[chain]
        reader = SignalSourceHistoryReaderV1(bridge.paths.history_db)
        try:
            with ShadowDecisionRuntimeV1(
                root=self.paths.runtime_root(chain),
                config=self._runtime_config(chain, reader),
                trigger_source=_JsonlTriggerSourceV1(bridge.paths.trigger_jsonl),
                code_head=self.contract["code_head"],
                allow_test_root=(getattr(self, "_closing_from_seal", False)
                                 or getattr(self, "_recovering_close", False)),
            ) as runtime:
                self._serve_runtime_drain_session(
                    chain, runtime, boundary=boundary,
                    commands=commands, results=results,
                )
        except BaseException as error:
            # Initialization errors happen before a command can emit its own
            # result.  Publish them so the manager never waits opaquely.
            results.put({
                "kind": "session_error", "chain": chain, "iteration": 0,
                "error": error, "exception_type": type(error).__name__,
                "message": str(error), "traceback": traceback.format_exc(),
                "owner_thread": threading.get_ident(),
            })
            raise
        finally:
            reader.close()

    def _close_main_thread_runtimes_for_parallel_drain(self) -> None:
        """Release main-thread connections before workers reopen the same roots."""
        for runtime in self.runtimes.values():
            runtime.close()
        for reader in self.history_readers.values():
            reader.close()
        self.runtimes.clear()
        self.history_readers.clear()

    def _reopen_main_thread_runtimes_after_parallel_drain(self) -> None:
        """Create fresh main-thread-owned handles for snapshot and replay."""
        for chain in self.chains:
            bridge = self.bridges[chain]
            reader = SignalSourceHistoryReaderV1(bridge.paths.history_db)
            try:
                runtime = ShadowDecisionRuntimeV1(
                    root=self.paths.runtime_root(chain),
                    config=self._runtime_config(chain, reader),
                    trigger_source=_JsonlTriggerSourceV1(bridge.paths.trigger_jsonl),
                    code_head=self.contract["code_head"],
                    allow_test_root=(getattr(self, "_closing_from_seal", False)
                                     or getattr(self, "_recovering_close", False)),
                )
            except BaseException:
                reader.close()
                raise
            if self._profiler().enabled:
                runtime.decision_timing = DecisionTimingRecorderV1()
            self.history_readers[chain] = reader
            self.runtimes[chain] = runtime

    def _profile_cycle_detail(
        self, acquired: Any, bridge_rows: Mapping[str, Any],
        runtime_rows: Mapping[str, Any], capture_rows: Mapping[str, Any],
        *, now_utc: str | None = None,
    ) -> dict[str, Any]:
        """Compact queue/provider view of one cycle from values already in hand.

        Only values the stages already computed are read; any figure that would
        need a new full-table scan is deliberately absent (see the report).
        """
        chains: dict[str, Any] = {}
        for chain in self.chains:
            bridge = self.bridges.get(chain)
            view: dict[str, Any] = {}
            intake = bridge_rows.get(chain)
            view["intake"] = {
                **_pick(intake, (
                    "backlog", "rows_selected", "rows_scanned_by_source",
                    "triggers_emitted", "duplicates", "point_in_time_rejections",
                    "intake_paused", "cycle_duration_ms",
                )),
                **(getattr(bridge, "last_cycle_profile", None) or {}),
                # O(1) singleton-row read; a stalled frontier is otherwise
                # hidden by the ledger draining the already-closed prefix.
                **_frontier_view_v1(
                    bridge, backlog=(intake or {}).get("backlog") if isinstance(intake, Mapping) else None,
                    now_utc=now_utc,
                ),
            }
            runtime = runtime_rows.get(chain)
            if isinstance(runtime, Mapping):
                view["runtime"] = {
                    **_pick(runtime, (
                        "triggers_seen", "evaluations_total", "pending", "failures",
                        "oldest_pending_age_seconds", "admission", "states",
                    )),
                    "waiting": (runtime.get("queue_pressure") or {}).get("waiting"),
                    "pressure": (runtime.get("queue_pressure") or {}).get("state"),
                    "profile": getattr(self.runtimes.get(chain), "last_cycle_profile", None) or {},
                    "decision_timing": runtime.get("decision_timing") or {},
                }
            capture = capture_rows.get(chain)
            if isinstance(capture, Mapping):
                view["capture"] = _pick(capture, (
                    "scheduler_backlog", "oldest_due_age_seconds", "cursor_sequence",
                    "decisions_discovered_this_cycle", "outcomes_recorded_this_cycle",
                    "cycle_latency_ms", "phase_latency_ms", "counts_by_state",
                    "cycle", "recorded_at_utc", "capture_limits", "late_outcomes_requeued_this_cycle",
                ))
            worker = self.capture_workers.get(chain)
            if worker is not None:
                view["worker"] = {
                    "state": worker.state,
                    "cycles_completed": worker.cycles_completed,
                }
            chains[chain] = view
        return {
            "acquired": len(acquired),
            "scheduler": dict(getattr(self.acquirer, "scheduler_stats", {}) or {}),
            "chains": chains,
            "providers": provider_snapshot_v1(self.acquirer),
        }

    def _evidence_report(self, *, full: bool) -> dict[str, Any]:
        """Build the ``feature_evidence/report.json`` content.

        ``full=False`` (every manager cycle) never replays the evidence store:
        ``processed_source_identities``, ``counts`` and ``providers`` come from
        SQL aggregates and are identical to the full values.  The ``acquisition``
        block (replay status, acquisition/final counts, unresolved/duplicate
        lists, replay digest) needs every snapshot decoded, so it is carried
        over from the last full computation and ``acquisition_as_of_utc`` says
        when that was.  The full path runs at pipeline open, after every
        checkpoint and at finalization.
        """
        prof = self._profiler()
        store = self.evidence_store
        cached = getattr(self, "_evidence_acquisition_cache", None)
        full = full or cached is None
        report: dict[str, Any] = {
            "cycles": 1,
            "processed_source_identities": _timed(prof, "report.plans", store.plan_count),
            "gate_policy_digest": self.acquirer.gate.policy_digest,
            "scheduler": dict(self.acquirer.scheduler_stats),
        }
        if full:
            deadline = _live_checkpoint_deadline.get()
            if deadline is None:
                summary = _timed(prof, "report.summary", store.summary)
            else:
                summary = _timed(prof, "report.summary", store.summary, deadline=deadline)
            report.update(summary)
            as_of = utc_now()
            self._evidence_acquisition_cache = (summary["acquisition"], as_of)
        else:
            report.update(_timed(prof, "report.summary", store.summary_light))
            report["acquisition"], as_of = cached
        report["acquisition_as_of_utc"] = as_of
        report["acquisition_report_mode"] = "FULL" if full else "CARRIED_FROM_LAST_FULL"
        report["solana_rpc_endpoint"] = getattr(self, "rpc_endpoint_kind", "unknown")
        developer_memory = getattr(self, "developer_memory", None)
        if developer_memory is not None:
            report["developer_memory"] = {
                "path": str(self.paths.developer_memory_db),
                "scope": "per-campaign",
                "counts": developer_memory.counts(),
            }
        return report

    def _write_evidence_report(self, *, full: bool) -> None:
        report = self._evidence_report(full=full)
        with self._profiler().stage("report.write"):
            _atomic_json(self.paths.feature_root / "report.json", report)

    def _refresh_full_evidence_report(self) -> None:
        """Full-replay ``report.json`` (checkpoint and finalization path).

        Exceptions propagate exactly as the former per-cycle summary did.  A
        pipeline whose evidence store is not open has nothing to report.
        """
        if getattr(self, "evidence_store", None) is None:
            return
        if getattr(self, "acquirer", None) is None:
            if getattr(self, "_recovering_close", False):
                path = self.paths.feature_root / "report.json"
                _atomic_json(path, {
                    **_read_json(path), **self.evidence_store.summary(),
                    "acquisition_as_of_utc": utc_now(), "acquisition_report_mode": "FULL",
                })
            return
        with self._profiler().stage("report.full_refresh"):
            self._write_evidence_report(full=True)

    def _restore_pipeline_boundary(self) -> None:
        """Recover the live clock floor before running acquisition or intake."""
        floors = []
        for chain in self.chains:
            frontier = self.bridges[chain].state.publication_frontier_meta()
            if frontier is not None:
                floors.append(frontier["closed_through_utc"])
            paths = ProspectiveCapturePathsV1.from_root(self.paths.prospective_root(chain))
            for path, table, column in (
                (paths.capture_state_db, "prospective_capture_telemetry_v1", "recorded_at_utc"),
                (paths.outcome_db, "outcome_observation_v1", "evaluation_boundary_utc"),
            ):
                if path.is_file():
                    with closing(_readonly(path)) as db:
                        # An interrupted first startup may have created the
                        # SQLite file before initializing its telemetry table.
                        if not db.execute(
                            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,),
                        ).fetchone():
                            continue
                        boundary, = db.execute(f"SELECT MAX({column}) FROM {table}").fetchone()
                    if boundary is not None:
                        floors.append(boundary)
        history = _CheckpointHistory(self.paths)
        timestamps = list(map(parse_utc, floors))
        if history.recorded_at is not None:
            timestamps.append(history.recorded_at)
        self._last_pipeline_boundary = max(timestamps, default=None)

    def _clock_behind(self, boundary: str, *, include_capture: bool = False) -> bool:
        current = parse_utc(boundary)
        floor = getattr(self, "_last_pipeline_boundary", None)
        if floor is not None and current < floor:
            return True
        if include_capture:
            return any(
                current < floor
                for worker in getattr(self, "capture_workers", {}).values()
                if (floor := getattr(worker, "boundary_floor", None)) is not None
            )
        return False

    def _wait_for_clock(self, deadline: float, *, stop_at: datetime | None = None) -> bool:
        """Wait for the durable floor, or yield to the normal stop path."""
        lifecycle = _read_json(self.paths.lifecycle)
        reasons = sorted(set(lifecycle["reason_codes"]) | {"CLOCK_BEHIND_DURABLE_FLOOR"})
        while True:
            boundary = utc_now()
            if stop_at is not None and (self.paths.stop_request.exists() or parse_utc(boundary) >= stop_at):
                self._start_close_budget()
                return False
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise RuntimeError("CLOCK_ROLLBACK_EXCEEDED_BOUND")
            if not self._clock_behind(boundary, include_capture=True):
                return True
            floors = [getattr(self, "_last_pipeline_boundary", None)]
            floors.extend(getattr(worker, "boundary_floor", None) for worker in self.capture_workers.values())
            gap = (max(floor for floor in floors if floor is not None) - parse_utc(boundary)).total_seconds()
            _transition(self.paths, lifecycle["state"], reason_codes=reasons, clock_gap_seconds=gap)
            self._write_heartbeat(clock_wait_utc=boundary)
            time.sleep(max(0.0, min(CLOCK_WAIT_POLL_SECONDS, deadline - time.monotonic())))

    def _pipeline_cycle(self, *, open_missing: bool = False, full_report: bool = False) -> dict[str, Any]:
        started = time.monotonic()
        # Fail closed: a failed capture worker stops the cycle before any work.
        for worker in self.capture_workers.values():
            worker.raise_if_failed()
        if getattr(self, "_last_pipeline_boundary", None) is not None and self._clock_behind(utc_now()):
            return {"clock_behind": True}
        assert self.acquirer is not None and self.evidence_store is not None
        prof = self._profiler()
        with prof.stage("load_fused_candidates"):
            assert self._fused_loader is not None
            candidates = self._fused_loader.load()
        with prof.stage("acquire"):
            if getattr(getattr(self, "policy", None), "candidate_register", False):
                acquired = self._acquire_with_candidate_register(candidates)
            else:
                acquired = self.acquirer.acquire(candidates)
        if self.paths.stop_request.exists():
            return {"stop_requested": True}
        if getattr(self, "_curve_supply_rpc", None) is not None:
            with prof.stage("curve_mint_supply"):
                self._capture_curve_mint_supply()
            if self.paths.stop_request.exists():
                return {"stop_requested": True}
        # Source-history rows are persisted by acquire().  The bridge must use
        # a boundary created *after* that durable write; otherwise the final
        # batch is intentionally deferred and a drain that acquires again can
        # never converge.
        now = utc_now()
        if self._clock_behind(now):
            return {"clock_behind": True}
        self._last_pipeline_boundary = parse_utc(now)
        bridge_rows: dict[str, Any] = {}
        runtime_rows: dict[str, Any] = {}
        capture_rows: dict[str, Any] = {}
        for chain in self.chains:
            earliest_receipt = canonical_utc(self._last_pipeline_boundary.isoformat())
            with prof.stage(f"bridge.{chain}"):
                bridge_rows[chain] = self.bridges[chain].process_cycle(
                    evaluated_at_utc=earliest_receipt, receipt_clock=utc_now,
                )
            if bridge_rows[chain].get("clock_behind"):
                return {"clock_behind": True}
            bridge_boundary = bridge_rows[chain].get("timestamp_utc", earliest_receipt)
            self._last_pipeline_boundary = max(self._last_pipeline_boundary, parse_utc(bridge_boundary))
            if open_missing and chain not in self.runtimes:
                with prof.stage(f"open_runtime.{chain}"):
                    self._open_chain_runtime(chain)
            if chain in self.runtimes:
                with prof.stage(f"runtime.{chain}"):
                    runtime_rows[chain] = self.runtimes[chain].process_cycle(
                        now_utc=bridge_boundary,
                    )
            worker = self.capture_workers.get(chain)
            if worker is not None and worker.last_payload is not None:
                capture_rows[chain] = worker.last_payload
        self._write_evidence_report(full=full_report)
        self._sync_candidate_admission()
        prof.safe(lambda: prof.set(**self._profile_cycle_detail(
            acquired, bridge_rows, runtime_rows, capture_rows, now_utc=now,
        )))
        result = {
            "acquired": len(acquired), "bridges": bridge_rows,
            "runtimes": runtime_rows, "captures": capture_rows,
        }
        with prof.stage("admitted_watch_report"):
            watch = self._write_admitted_watch_report()
        if watch is not None:
            result["admitted_token_watch"] = watch
        self._last_cycle_result = result
        if getattr(self, "strict_evidence", False):
            work_until = started + min(LIVE_CHECKPOINT_CYCLE_SECONDS, self.policy.cycle_interval_seconds)
            if time.monotonic() < work_until:
                cuts = [row.get("market_highwater") for row in bridge_rows.values()]
                market_cut = {"market_through": min(cuts)} if cuts and None not in cuts else {}
                with prof.stage("evidence_prefix"):
                    result["evidence_prefix"] = _strict_identity_checkpoint(self.paths, work_until=work_until, **market_cut)
        else:
            self._record_provenance_comparison()
        return result

    def _record_provenance_comparison(self) -> None:
        if (comparison_enabled_v1() and self.evidence_store is not None and self.bridges
                and getattr(self, "_close_deadline", None) is None and not self.paths.stop_request.exists()):
            def record():
                minimum = self.policy.minimum_free_disk_bytes
                require_comparison_disk_reserve_v1(self.paths.root, minimum)
                report = attempt_comparison_v1("cycle", lambda: compare_campaign_v1(
                    self.evidence_store, self.paths.market_db, self.bridges, utc_now,
                    minimum_free_disk_bytes=minimum,
                ))
                write_comparison_report_v1(
                    self.paths.root / "reports/provenance-comparison.json", report, minimum_free_disk_bytes=minimum,
                )

            attempt_comparison_v1("report", record)

    def _acquire_with_candidate_register(self, candidates):
        path = self.paths.root / REGISTER_FILENAME
        try:
            stamp = utc_now()
            by_id = {candidate.source_identity: candidate for candidate in self._fused_loader.new_candidates}
        except Exception as exc:
            record_drop(path, "acquisition_setup", exc)
            try:
                return self.acquirer.acquire(candidates)
            finally:
                self._drain_mint_supplies()
        events = []

        def register(candidate, rank, decision, reasons):
            try:
                new = by_id.pop(candidate.source_identity, None)
                if new is not None or decision == "SELECTED":
                    events.append((
                        "acquisition", stamp, candidate.chain, candidate.token_address, None, "FUSED_SNAPSHOTS",
                        stamp, None, candidate.source_identity, decision, reasons[0] if decision == "DISCARDED" else None,
                        rank, {
                            "reason_codes": reasons, "observed_at": candidate.observed_at_utc,
                            "fields": dict(candidate.activity_metrics), "budget": {
                                "max_candidates": self.acquirer.gate.max_candidates_per_cycle,
                                "queue_limit": self.acquirer.gate.max_tokens_queued,
                                "rpc_per_minute": self.policy.rpc_max_requests_per_minute,
                                "gmgn_per_minute": self.policy.gmgn_max_requests_per_minute,
                            },
                        },
                    ))
            except Exception as exc:
                record_drop(path, "acquisition_candidate", exc)

        try:
            with self._profiler().stage("acquire.evidence"):
                acquired = self.acquirer.acquire(candidates, register=register)
            for candidate in tuple(by_id.values()):
                register(candidate, None, "DISCARDED", ["DUPLICATE_TOKEN_SNAPSHOT"])
            return acquired
        finally:
            def sample_fields():
                with closing(readonly(self.paths.market_db)) as market:
                    if not discard_sample.table_exists(market, "gecko_shadow_v1_observations"):
                        return events
                    enriched = []
                    for event in events:
                        if event[2] == "solana":
                            pool, observation, facts = acquisition_market_facts(market, event[8], event[3], event[6])
                            event = (*event[:4], pool, *event[5:7], observation, *event[8:-1], event[-1] | facts)
                        enriched.append(event)
                    return enriched

            sampling = getattr(self.policy, "discard_sample_requests_per_hour", None) is not None
            if events:
                with self._profiler().stage("acquire.register"):
                    record_candidates(sample_fields if sampling else events, path, count=len(events), operation="acquisition")
            self._drain_mint_supplies()

    def _observe_mint_supply(self, *sample):
        try:
            self._mint_supply_samples.put(sample)
        except Exception as exc:
            record_drop(self.paths.root / REGISTER_FILENAME, "mint_supply_observer", exc)

    def _capture_curve_mint_supply(self):
        config = self.admission_profiles["solana"]
        path = self.paths.root / REGISTER_FILENAME
        at = utc_now()
        try:
            with closing(readonly(self.paths.market_db)) as market, closing(readonly(path)) as register:
                market.execute("BEGIN")
                register.execute("BEGIN")
                market_top, register_top = observation_highwater_v1(market), supply_highwater(register)
                eligible = []
                latest = self._fused_loader.new_candidates
                for candidate in latest:
                    if candidate.chain != "solana":
                        continue
                    sid = candidate.source_identity
                    raw = market.execute("SELECT snapshot_json,quality_json FROM fused_v1_snapshots WHERE snapshot_id=?",
                                         (sid,)).fetchone()
                    snapshot = DurableDecisionIntakeBridgeV1.fused_candidate_for_scope(
                        "solana", "mainnet", sid, *raw, legacy_receipt=False,
                    ).fused_snapshot
                    verdict = snapshot_admission_v1(
                        config, market, snapshot, None, highwater=market_top, evaluated_at_utc=at,
                        supply_register=register, mint_supply_highwater=register_top,
                    )
                    failures = [rule["field"] for rule in verdict["rules"]
                                if rule["reason"] not in ("IN_RANGE", "MISSING_PASS")]
                    facts = verdict["market_facts"]
                    fdv = facts.get("fdv_usd") or {}
                    if (failures == ["fdv_usd"] and fdv.get("basis") == VALUATION_BASIS
                            and fdv.get("detail") in ("MINT_SUPPLY_UNAVAILABLE_AT_CUTOFF", "MINT_SUPPLY_STALE")):
                        eligible.append((-(facts["liquidity_usd"]["value"] or 0), candidate.token_address, sid))
            if eligible:
                _, token, sid = min(eligible)
                if reserve_mint_supply_probe(path, token, sid, utc_now()):
                    self._curve_supply_rpc.capture_mint_supply(
                        token, limit=AcquisitionLimit(time.monotonic() + 2.0, self.paths.stop_request.exists),
                    )
        except ProviderError:
            pass  # The shared RPC client records provider and budget errors.
        except (sqlite3.Error, OSError, TypeError, ValueError) as exc:
            record_drop(path, "curve_mint_supply_probe", exc)
        finally:
            self._drain_mint_supplies()

    def _drain_mint_supplies(self):
        queue = getattr(self, "_mint_supply_samples", None)
        if queue is None:
            return
        samples = []
        try:
            while True:
                try:
                    samples.append(queue.get_nowait())
                except Empty:
                    break
            if samples:
                record_mint_supplies(self.paths.root / REGISTER_FILENAME, samples, utc_now())
        except Exception as exc:
            record_drop(self.paths.root / REGISTER_FILENAME, "mint_supply_drain", exc, max(1, len(samples)))

    def _sync_candidate_admission(self, *, at_close=False) -> None:
        if not getattr(getattr(self, "policy", None), "candidate_register", False):
            return
        path = self.paths.root / REGISTER_FILENAME
        sync = {"sync_complete": False, "admission_backlog": dict.fromkeys(self.chains)}
        try:
            options = {}
            if at_close:
                options = {"max_pages": CLOSE_ADMISSION_PAGES,
                           "deadline": time.monotonic() + self._close_wait(180.0) / 3}
            sync = sync_admission(path, {
                chain: self.paths.intake_root(chain) / "bridge-state.sqlite3" for chain in self.chains
            }, **options)
        except Exception as exc:
            record_drop(path, "admission_sync", exc)
        if at_close:
            try:
                self._candidate_register_close = candidate_register_report(
                    path, sync, seal_writer=self.policy.close_certification,
                )
            except Exception as exc:
                record_drop(path, "register_report", exc)
                self._candidate_register_close = {
                    "status": "INCOMPLETE", "sync_complete": False, "admission_backlog": dict.fromkeys(self.chains),
                    "dropped_writes": None, "report_error": type(exc).__name__,
                }

    def _write_heartbeat(self, *, clock_wait_utc: str | None = None) -> bool:
        """Atomically rewrite ``reports/heartbeat.json`` (O(1), never raises).

        Cursors are values the finished cycle already holds (the bridge
        frontier generation is the O(1) singleton row).
        """
        try:
            result = getattr(self, "_last_cycle_result", None)
            result = result if isinstance(result, Mapping) else {}
            if clock_wait_utc is None:
                self._heartbeat_cycles = getattr(self, "_heartbeat_cycles", 0) + 1
                self._heartbeat_cycle_at = utc_now()
            cursors: dict[str, Any] = {}
            for chain in self.chains:
                runtime = (result.get("runtimes") or {}).get(chain)
                capture = (result.get("captures") or {}).get(chain)
                bridge = getattr(self, "bridges", {}).get(chain)
                cursors[chain] = {
                    "frontier_generation": None if bridge is None else _frontier_view_v1(
                        bridge, backlog=None, now_utc=None,
                    ).get("frontier_generation"),
                    "evaluations_total": runtime.get("evaluations_total") if isinstance(runtime, Mapping) else None,
                    "capture_cursor_sequence": capture.get("cursor_sequence") if isinstance(capture, Mapping) else None,
                }
            _atomic_json(self.paths.root / "reports" / HEARTBEAT_FILENAME, {
                "schema_version": HEARTBEAT_SCHEMA_V1,
                "campaign_id": self.paths.campaign_id,
                "cycle_count": getattr(self, "_heartbeat_cycles", 0),
                "last_cycle_completed_utc": getattr(self, "_heartbeat_cycle_at", None),
                **({"clock_wait_utc": clock_wait_utc} if clock_wait_utc is not None else {}),
                "pid": os.getpid(),
                "process_create_time": _process_create_time(os.getpid()),
                "cursors": cursors,
            })
            return True
        except Exception:  # noqa: BLE001 - observation must never fail a cycle
            self._heartbeat_errors = getattr(self, "_heartbeat_errors", 0) + 1
            return False

    def _record_restart(
        self, previous: Mapping[str, Any] | None, *, previous_state: Any,
        restarted_at_utc: str,
    ) -> bool:
        """Append one ``restarts.jsonl`` line when another process left a heartbeat."""
        try:
            if previous is None or not written_by_another_process_v1(
                previous, pid=os.getpid(), create_time=_process_create_time(os.getpid()),
            ):
                return False
            modes: dict[str, Any] = {}
            for chain in self.chains:
                for label, owner in (
                    ("bridge", getattr(self, "bridges", {}).get(chain)),
                    ("runtime", getattr(self, "runtimes", {}).get(chain)),
                ):
                    mode = getattr(getattr(owner, "state", None), "integrity_check_mode", None)
                    if mode is not None:
                        modes[f"{label}.{chain}"] = mode
            return append_restart_record_v1(self.paths.root / "reports" / RESTARTS_FILENAME, {
                "schema_version": RESTART_SCHEMA_V1,
                "campaign_id": self.paths.campaign_id,
                "restarted_at_utc": restarted_at_utc,
                "gap_seconds": gap_seconds_v1(
                    previous.get("last_cycle_completed_utc"), restarted_at_utc,
                ),
                "previous_heartbeat": dict(previous),
                "previous_lifecycle_state": previous_state,
                "integrity_check_modes": modes,
            })
        except Exception:  # noqa: BLE001
            return False

    def _drain_checkpoint(self, *, max_cycles: int = 8, timeout_seconds: float = 60.0) -> dict[str, Any]:
        """Converge the already-durable checkpoint prefix without acquisition.

        The market producer may continue to append fused observations while a
        campaign is RUNNING.  Checkpointing therefore takes a fixed boundary
        and never calls the acquirer: it drains only evidence already durable
        at that boundary.  This prevents a moving frontier from blocking the
        hot path while retaining exact identity anti-joins.
        """
        if max_cycles < 1 or timeout_seconds <= 0:
            raise ValueError("invalid checkpoint drain bounds")
        deadline = time.monotonic() + timeout_seconds
        bounded = _live_checkpoint_deadline.get() is not None
        # Workers are held for the whole checkpoint: the sequential code never
        # ran the capture in these steps, so neither may the worker.
        for worker in self.capture_workers.values():
            remaining = deadline - time.monotonic()
            if bounded and remaining <= 0:
                return {"status": "DEFERRED", "stage": "drain.hold"}
            try:
                worker.hold(timeout_seconds=min(CAPTURE_WORKER_HOLD_TIMEOUT_SECONDS, remaining)
                            if bounded else CAPTURE_WORKER_HOLD_TIMEOUT_SECONDS)
            except CaptureWorkerTimeoutV1:
                if not bounded:
                    raise
                return {"status": "DEFERRED", "stage": "drain.hold"}
        prof = self._profiler()
        unsynced = set(self.chains)

        def should_yield() -> bool:
            return time.monotonic() >= deadline

        def deferred(stage: str) -> dict[str, Any]:
            prof.set(drain_deferred_stage=stage)
            return {**latest, "status": "DEFERRED", "stage": stage, "unsynced_capture": sorted(unsynced)}

        # A bridge publication frontier is deliberately chronological: after a
        # no-backlog pass it closes that frontier and rejects a second closure
        # with the same evaluated_at value.  Bridge once at the fixed durable
        # prefix, then let only downstream runtime/capture work converge.  A
        # residual anti-join after that first bridge is a real non-convergence
        # and must fail safe; reopening it with the same boundary would both
        # violate the bridge contract and mask the defect.
        bridge_started = time.monotonic()
        acquired_highwaters = {}
        market_highwaters = {}
        with ExitStack() as views:
            intake = {chain: views.enter_context(self.bridges[chain].pinned_cycle()) for chain in self.chains}
            boundary = utc_now()
            if self._clock_behind(boundary, include_capture=True):
                return {"status": "DEFERRED", "clock_behind": True, "boundary_utc": boundary, "cycle": 0}
            self._last_pipeline_boundary = parse_utc(boundary)
            latest: dict[str, Any] = {"boundary_utc": boundary, "cycle": 0}
            for chain in self.chains:
                stage = f"drain.bridge.{chain}"
                if should_yield():
                    return deferred(stage)
                with prof.stage(stage):
                    bridge = intake[chain](evaluated_at_utc=boundary, should_yield=should_yield)
                if bridge.get("deadline_reached"):
                    return deferred(stage)
                if "acquired_highwater" in bridge:
                    acquired_highwaters[chain] = bridge["acquired_highwater"]
                if "market_highwater" in bridge:
                    market_highwaters[chain] = bridge["market_highwater"]
        market_cut = ({"market_through": min(market_highwaters.values())}
                      if market_highwaters and market_highwaters.keys() == set(self.chains) else {})
        latest.update(market_cut)
        bridge_seconds = round(time.monotonic() - bridge_started, 3)
        prof.set(drain_bridge_seconds=bridge_seconds)
        for cycle in range(1, max_cycles + 1):
            for chain in self.chains:
                stage = f"drain.runtime.{chain}"
                if should_yield():
                    return deferred(stage)
                with prof.stage(stage):
                    runtime = self.runtimes[chain].process_cycle(now_utc=boundary, should_yield=should_yield)
                if runtime.get("deadline_reached") or runtime.get("clock_behind") or should_yield():
                    return deferred(stage)
                stage = f"drain.capture.{chain}"
                with prof.stage(stage):
                    try:
                        capture = self.capture_workers[chain].sync(
                            boundary, timeout_seconds=min(CAPTURE_WORKER_SYNC_TIMEOUT_SECONDS,
                                                          max(0.001, deadline - time.monotonic()))
                            if bounded else CAPTURE_WORKER_SYNC_TIMEOUT_SECONDS,
                            deadline_monotonic=deadline,
                        )
                    except CaptureWorkerTimeoutV1:
                        if not bounded:
                            raise
                        return deferred("drain.capture_wait")
                if capture.get("deadline_reached"):
                    return deferred(stage)
                unsynced.discard(chain)
            try:
                with prof.stage("drain.identity_audit"):
                    if getattr(self, "strict_evidence", False):
                        identity = _strict_identity_checkpoint(self.paths, work_until=deadline, **market_cut)
                    else:
                        identity = _identity_audit(
                            self.paths, should_yield=should_yield, acquired_highwaters=acquired_highwaters,
                        )
            except _CheckpointDrainDeferred:
                return deferred("drain.identity_audit")
            latest = {"boundary_utc": boundary, "cycle": cycle, "identity": identity, **market_cut}
            if identity["failures"] == 0:
                return latest
            if getattr(self, "strict_evidence", False) and identity["status"] == "MISMATCH":
                break
        if getattr(self, "strict_evidence", False) and latest.get("identity", {}).get("status") == "PENDING":
            return deferred("drain.identity_audit")
        _atomic_json(self.paths.root / "reports/checkpoint-drain-failure.json", {
            "schema_version": "m3m3-prospective-calibration-checkpoint-drain/v1",
            "campaign_id": self.paths.campaign_id,
            "recorded_at_utc": utc_now(),
            "max_cycles": max_cycles,
            "timeout_seconds": timeout_seconds,
            "bridge_seconds": bridge_seconds,
            "result": latest,
        })
        raise RuntimeError("CHECKPOINT_IDENTITY_DRAIN_FAILED")

    def _live_checkpoint(self, started: float, *, full_audit: bool):
        """Give provenance-enabled checkpoints their own bounded work slice."""
        budget_start = time.monotonic() if self.strict_evidence else started
        deadline = budget_start + LIVE_CHECKPOINT_CYCLE_SECONDS
        token = _live_checkpoint_deadline.set(deadline)
        prof = self._profiler()
        checkpoint = drain = None
        holding = False
        try:
            remaining = _checkpoint_time_left()
            holding = True
            with prof.stage("drain"):
                drain = (self._drain_checkpoint() if remaining is None else
                         self._drain_checkpoint(timeout_seconds=min(remaining, LIVE_CHECKPOINT_DRAIN_SECONDS)))
            if drain and (drain.get("clock_behind") or drain.get("stage") in {"drain.hold", "drain.capture_wait"}):
                return checkpoint, drain
            _checkpoint_time_left()
            options = {"full_audit": True} if full_audit else {}
            if self.strict_evidence and drain and "market_through" in drain:
                options["market_through"] = drain["market_through"]
            with prof.stage("build_checkpoint"):
                checkpoint = self._checkpoint(**options)
            _checkpoint_time_left()
            refresh_summary = full_audit or getattr(self, "_live_integrity", None) is None
            if not self.strict_evidence and refresh_summary:
                self._refresh_full_evidence_report()
                _checkpoint_time_left()
            with prof.stage("rolling_replay"):
                self._rolling_replay()
            if self.strict_evidence and refresh_summary:
                # Finalization depends on this replay prefix. The live display
                # already carries an explicit timestamp for the last full summary.
                _checkpoint_time_left()
                self._refresh_full_evidence_report()
        except (_CheckpointDrainDeferred, sqlite3.Error, TimeoutError) as exc:
            if deadline is None or (
                not isinstance(exc, _CheckpointDrainDeferred) and time.monotonic() < deadline
            ):
                raise
            prof.set(checkpoint_budget_exhausted=True)
        finally:
            _live_checkpoint_deadline.reset(token)
            if holding:
                resume_until = time.monotonic() + LIVE_CHECKPOINT_RESUME_SECONDS
                for chain, worker in self.capture_workers.items():
                    resume_args = {}
                    if drain and chain in drain.get("unsynced_capture", ()):
                        resume_args["deferred_boundary_utc"] = drain["boundary_utc"]
                    try:
                        worker.resume(timeout_seconds=CAPTURE_WORKER_HOLD_TIMEOUT_SECONDS if deadline is None else
                                      max(0.001, resume_until - time.monotonic()), **resume_args)
                    except CaptureWorkerTimeoutV1:
                        if deadline is None:
                            raise
                        # RESUME is already queued behind the in-flight capture.
                        prof.set(checkpoint_resume_pending=True)
        return checkpoint, drain

    def _checkpoint(self, *, full_audit: bool = False, check_evidence_budget=None, market_through=None,
                    close_integrity=None) -> dict[str, Any]:
        if self._reference_failed() and not (self.paths.root / REFERENCE_FAILURE_MARKER).exists():
            self._record_reference_failure()
        checkpoint = build_checkpoint_v1(
            self.paths, started_at_utc=self.contract["created_at_utc"],
            profiler=self._profiler(), full_audit=full_audit,
            originals_blocked=self._originals_blocked(),
            check_evidence_budget=check_evidence_budget, market_through=market_through,
            **({"close_integrity": close_integrity} if close_integrity is not None else {}),
            **({"live_integrity": self._live_integrity} if getattr(self, "_live_integrity", None) else {}),
            signal_health_tail=getattr(self, "_checkpoint_signal_health", None),
            capture_cycles={
                chain: getattr(worker, "last_payload", None)
                for chain, worker in getattr(self, "capture_workers", {}).items()
            },
        )
        durable = checkpoint["durable_counts"]
        latest_evidence = checkpoint["recorded_at_utc"] if (
            durable["market_fused_snapshots"] not in (0, UNKNOWN)
            and durable["feature_snapshots_final"] not in (0, UNKNOWN)
        ) else None
        reasons = []
        if self._reference_failed() or REFERENCE_WORKER_FAILED in _readiness_blockers(checkpoint.get("readiness")):
            reasons.append(REFERENCE_WORKER_FAILED)
        if self._originals_blocked():
            reasons.append(ORIGINALS_REJECTED)
        if latest_evidence is None:
            reasons.append("NO_RECENT_DURABLE_EVIDENCE")
        if checkpoint["temporal_audit"]["violations"] not in (0, UNKNOWN):
            reasons.append("TEMPORAL_INTEGRITY_VIOLATION")
        if checkpoint.get("sqlite_integrity_failures"):
            reasons.append("SQLITE_INTEGRITY_FAILED")
        if checkpoint.get("sqlite_integrity_status") == "PENDING":
            reasons.append("SQLITE_INTEGRITY_PENDING")
        if any(
            seconds > SQLITE_INTEGRITY_SLOW_SECONDS
            for seconds in checkpoint.get("sqlite_integrity_elapsed_seconds", {}).values()
        ):
            reasons.append("SQLITE_INTEGRITY_CHECK_SLOW")
        if checkpoint["resource_health"]["campaign_bytes"] > self.policy.max_disk_bytes:
            reasons.append("CAMPAIGN_DISK_BUDGET_EXCEEDED")
        if checkpoint["resource_health"]["disk_free_bytes"] < self.policy.minimum_free_disk_bytes:
            reasons.append("MINIMUM_FREE_DISK_BREACHED")
        rolling = _optional_json(self._rolling_path) or {}
        if any(record.get("last_status") == "TIMEOUT" for record in rolling.get("chains", {}).values()):
            reasons.append("ROLLING_REPLAY_TIMEOUT")
        elapsed = (
            parse_utc(checkpoint["recorded_at_utc"])
            - parse_utc(self.contract["created_at_utc"])
        ).total_seconds()
        # The guard projects this campaign's planned duration; the 30-day
        # forecast stays in the checkpoint as information only.
        planned_forecast = (
            checkpoint["resource_health"]["growth_bytes_per_hour"]
            * self.policy.duration_seconds / 3600.0
        )
        if (
            elapsed >= 3600
            and planned_forecast > self.policy.max_disk_bytes
        ):
            reasons.append("DISK_GROWTH_FORECAST_EXCEEDS_BUDGET")
        if checkpoint["durable_counts"].get("feature_snapshots_pending") == UNKNOWN:
            reasons.append("PENDING_EVIDENCE_UNMEASURABLE")
        if checkpoint.get("identity_audit", {}).get("duplicate_final_snapshots") == UNKNOWN:
            reasons.append("DUPLICATE_FINALS_UNMEASURABLE")
        if getattr(self, "strict_evidence", False) and checkpoint["identity_audit"]["status"] != "MATCH":
            reasons.append("EVIDENCE_PREFIX_UNCERTIFIED")
        self._last_checkpoint_reasons = sorted(set(reasons))
        state = "RUNNING" if not reasons else "DEGRADED"
        if (_optional_json(self.paths.lifecycle) or {}).get("state") == "STOPPING":
            state = "STOPPING"
        _transition(
            self.paths, state,
            manager_pid=os.getpid(),
            last_durable_evidence_at_utc=latest_evidence,
            last_checkpoint_id=checkpoint["checkpoint_id"],
            reason_codes=reasons,
        )
        self._record_provenance_comparison()
        return checkpoint

    def _remember_redirected_market_identity(self, config: CampaignConfig) -> None:
        """Prove that the Windows venv launcher's live child is our supervisor."""
        launcher = self.market_process
        if (self._redirected_market_identity is not None or launcher is None
                or self._market_launch_time is None or launcher.poll() is not None):
            return
        state = _optional_json(config.paths.state_file) or {}
        pid = state.get("supervisor_pid")
        created = state.get("process_create_time")
        if type(pid) is not int or pid <= 0 or pid == launcher.pid or type(created) not in (int, float):
            return
        lock = _optional_json(config.paths.lock_file) or {}
        if (state.get("state") != "RUNNING" or state.get("config") != config.public_payload()
                or lock.get("pid") != pid):
            return
        try:
            process = psutil.Process(pid)
            if (psutil.Process(launcher.pid).create_time() == self._market_launch_time
                    and process.ppid() == launcher.pid
                    and process.create_time() == created
                    and process.cmdline()[1:] == self._market_command()[1:]):
                self._redirected_market_identity = {"pid": pid, "process_create_time": created}
        except (psutil.Error, OSError):
            # The seal still requires a supervisor identity proved before exit.
            pass

    def _stop_market(self) -> None:
        attached = self._attached_market
        if attached is not None:
            config = self._market_config()
            identity = {"pid": attached.pid, "process_create_time": attached.create_time()}
            try:
                if _same_process_running(attached):
                    self._attached_descendants.update(attached.children(recursive=True))
                    _atomic_json(config.paths.supervisor_stop_request, identity)
                self._wait_for_market_exit(
                    attached, config, self._close_wait(45.0), "MARKET_SUPERVISOR_STOP_TIMEOUT",
                )
            except psutil.Error as error:
                if not process_disappeared(error, attached.pid):
                    raise
            if getattr(self, "_close_anchor", None):
                self._confirm_market_exit(identity)
                self._attached_market_stopped = True
            else:
                # The legacy process audit has no close anchor or seal.
                raw = _optional_json(config.paths.state_file) or {}
                self._attached_market_stopped = (
                    raw.get("state") == "STOPPED"
                    and raw.get("supervisor_pid") == identity["pid"]
                    and raw.get("process_create_time") == identity["process_create_time"]
                    and not config.paths.lock_file.exists()
                    and all(
                        row.get("state") == "STOPPED" for name, row in raw.get("workers", {}).items()
                        if name in WORKER_MODULES
                    )
                )
            orphans = self._measure_orphan_processes()
            if orphans["processes"] == UNKNOWN:
                self._fail_market_quiescence(_FINAL_PROCESS_UNKNOWN, orphans)
            if orphans["processes"]:
                self._fail_market_quiescence(_FINAL_PROCESS_ACTIVE, orphans)
            return
        if self.market_process is None:
            return  # No proof that this supervisor belongs to the campaign.
        config = self._market_config()
        if os.name == "nt":
            self._remember_redirected_market_identity(config)
        anchor = getattr(self, "_close_anchor", None)
        if self.market_process.poll() is None:
            if anchor:
                _atomic_json(config.paths.supervisor_stop_request, anchor["supervisor"])
            else:
                try:
                    request_stop(config)
                except (OSError, ValueError):
                    pass
        try:
            self.market_process.wait(timeout=self._close_wait(45.0))
        except subprocess.TimeoutExpired as error:
            raise TimeoutError("MARKET_SUPERVISOR_STOP_TIMEOUT") from error
        if anchor and self.market_process.returncode == 0:
            self._confirm_market_exit(anchor["supervisor"])

    def _wait_for_market_exit(self, process, config, timeout: float, reason: str) -> None:
        deadline = time.monotonic() + timeout
        while _same_process_running(process):
            lock = _optional_json(config.paths.lock_file)
            if lock is not None and lock.get("pid") != process.pid:
                raise ValueError("CLOSE_MARKET_IDENTITY_UNVERIFIABLE")
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError(reason)
            time.sleep(min(0.5, remaining))

    def _confirm_market_exit(self, expected: Mapping[str, Any]) -> None:
        try:
            self._verified_market_stop(expected)
        except (psutil.Error, OSError, ValueError, KeyError, TypeError) as error:
            raise TimeoutError("CLOSE_MARKET_SUPERVISOR_EXIT_PENDING") from error

    def _fail_market_quiescence(self, reason: str, orphans: Mapping[str, Any]) -> None:
        writers = self._measure_open_writers(self.paths.data_roots())
        _atomic_json(self.paths.root / "reports/final-cleanup.json", {
            "schema_version": "m3m3-prospective-calibration-cleanup/v2",
            "campaign_id": self.paths.campaign_id,
            "recorded_at_utc": utc_now(),
            "reason": reason,
            "open_writers": writers["count"],
            "orphan_processes": orphans["processes"],
            "process_audit": {"open_writers": writers, "orphan_processes": orphans},
        })
        raise RuntimeError(reason)

    def _market_supervisor_running(self) -> bool | None:
        if getattr(self, "_stop_seal", None):
            try:
                self._verified_market_stop(self._stop_seal["supervisor"])
            except (psutil.Error, ValueError, KeyError, TypeError, OSError):
                return None
            return False
        if self.market_process is not None:
            return self.market_process.poll() is None
        if self._attached_market is not None:
            if _same_process_running(self._attached_market):
                return True
            if self._attached_market_stopped:
                return False
        return None

    def _measure_open_writers(self, roots: Iterable[Path]) -> dict[str, Any]:
        """Count database handles still held by campaign-owned writers.

        Measured: file handles this manager process holds on campaign
        ``*.sqlite3`` / ``-wal`` / ``-shm`` files (any handle counts, because
        SQLite does not distinguish readers from writers at file level), plus
        the market supervisor child when it is still running.  Other
        processes' handles are not inspected (scope below); an inspection
        failure yields UNKNOWN, never 0.
        """
        audit: dict[str, Any] = {
            "status": "MEASURED", "count": UNKNOWN,
            "method": "psutil open_files of the manager process + market supervisor identity and exit",
            "scope": "manager process and the verified market supervisor; other processes and files outside the campaign roots are not inspected",
            # psutil documents that Windows open_files() may skip handles whose
            # name lookup is slow, so a measured 0 is a lower bound there.
            "completeness": "LOWER_BOUND" if os.name == "nt" else "COMPLETE_FOR_SCOPE",
            "pipeline_closed": bool(getattr(self, "_pipeline_closed", False)),
        }
        try:
            running = self._market_supervisor_running()
            if running is None:
                audit.update(status=UNKNOWN, reason="MARKET_SUPERVISOR_NOT_OWNED_BY_THIS_MANAGER")
                return audit
            prefixes = tuple(os.path.normcase(str(Path(root).resolve())) for root in roots)
            held = sorted(
                item.path for item in psutil.Process().open_files()
                if _is_database_file(item.path)
                and os.path.normcase(str(Path(item.path))).startswith(prefixes)
            )
            audit["held_database_files"] = held
            audit["market_supervisor_running"] = running
            audit["count"] = len(held) + (1 if running else 0)
        except (psutil.Error, OSError, ValueError) as error:
            audit.update(status=UNKNOWN, count=UNKNOWN, reason=type(error).__name__)
        return audit

    def _measure_orphan_processes(self) -> dict[str, Any]:
        """List live processes this manager launched and should have reaped.

        Measured: live, non-zombie descendants of the manager process plus the
        market supervisor Popen.  A process that was re-parented before this
        point is outside what the manager can see; that limit is stated in
        ``scope``.  A failed enumeration yields UNKNOWN, never ``[]``.
        """
        audit: dict[str, Any] = {
            "status": "MEASURED", "processes": UNKNOWN,
            "method": "psutil children(recursive) of the manager + verified market supervisor and observed descendants",
            "scope": (
                "the manager's current descendants and descendants observed before stopping an attached "
                "supervisor; earlier reparented processes can be invisible"
            ),
            "completeness": "LOWER_BOUND",
            "manager_pid": os.getpid(),
        }
        try:
            running = self._market_supervisor_running()
            if running is None:
                audit.update(status=UNKNOWN, reason="MARKET_SUPERVISOR_NOT_OWNED_BY_THIS_MANAGER")
                return audit
            found = []
            ignored_console_hosts = []
            children = set(psutil.Process().children(recursive=True))
            children.update(child for child in self._attached_descendants if _same_process_running(child))
            for child in children:
                try:
                    if child.status() == psutil.STATUS_ZOMBIE:
                        continue
                    # Windows has no zombie state: a child that already exited
                    # can stay enumerable while a handle to it is open, and
                    # psutil's Windows ``wait`` polls ``pid_exists`` after the
                    # process object signals, so ``wait(timeout=0)`` raises
                    # TimeoutExpired for an exited-but-still-enumerable PID.
                    # The helper asks the OS for the process state directly.
                    if _child_has_exited_v1(child):
                        continue
                    name = child.name()
                    if _is_own_console_host_v1(child, name):
                        ignored_console_hosts.append({"pid": child.pid, "name": name})
                        continue
                    found.append({"pid": child.pid, "name": name, "create_time": child.create_time()})
                except psutil.Error as error:
                    if not process_disappeared(error, child.pid):
                        raise
            audit["ignored_console_hosts"] = sorted(ignored_console_hosts, key=lambda item: item["pid"])
            if running:
                supervisor = self.market_process or self._attached_market
                if all(item["pid"] != supervisor.pid for item in found):
                    found.append({"pid": supervisor.pid, "name": "market-supervisor", "create_time": None})
            audit["processes"] = sorted(found, key=lambda item: item["pid"])
        except (psutil.Error, OSError, ValueError) as error:
            audit.update(status=UNKNOWN, processes=UNKNOWN, reason=type(error).__name__)
        return audit

    def _record_manager_exit(self, *, exit_code: int) -> None:
        """Record that ``run`` returned, so termination can be verified later."""
        record = _optional_json(self.paths.manager_pid)
        if record is None or record.get("pid") != os.getpid():
            return  # never stamp another manager's record
        _atomic_json(self.paths.manager_pid, {
            **record,
            "exit": {
                "recorded_at_utc": utc_now(), "exit_code": exit_code,
                "lifecycle_state": (_optional_json(self.paths.lifecycle) or {}).get("state"),
            },
        })

    def _final_sqlite_cleanup(self, *, final_checkpoint: Mapping[str, Any] | None = None) -> dict[str, Any]:
        """Checkpoint campaign-owned databases after all writers stop."""
        checkpoint = (
            final_checkpoint if final_checkpoint is not None
            else _checkpoint_history_source(self.paths, include_stores=True)
        )
        active_failures = checkpoint.get("sqlite_integrity_failures", [])
        failed_paths = {
            _store_identity(row["path"]) for row in active_failures
            if _valid_failure_row(row) and row["check"] != "history"
        }
        alive_workers = {
            chain: (
                _capture_worker_abandoned_or_failed(worker)
                and _capture_worker_alive(worker)
            )
            for chain, worker in self.capture_workers.items()
        }
        live_chains = {chain for chain, alive in alive_workers.items() if alive}
        # Collect every diagnostic that opens SQLite before the final checkpoint
        # pass.  Read-only access to a WAL-mode database can itself recreate the
        # ``-shm`` and an empty ``-wal`` on Windows.  If these audits run after
        # checkpointing, the cleanup report can claim zero sidecars and then
        # leave new ones behind as an artifact of building that same report.
        diagnostic_errors: dict[str, str] = {}
        previously_present = {_store_identity(name) for name in checkpoint.get("stores_seen", {})}

        def measure(name, reader, *args):
            try:
                return reader(*args, strict=True)
            except (sqlite3.Error, OSError) as error:
                diagnostic_errors[name] = type(error).__name__
                return UNKNOWN

        feature_db = self.paths.feature_root / "feature-evidence.sqlite3"
        pending_durable_work = measure(
            "pending_durable_work", _table_count,
            feature_db, "feature_evidence_snapshot_v1", "WHERE availability='PENDING'",
        )
        # Identity audit includes the capture stores. Do not open them while
        # their owning thread may still be writing; preserve uncertainty.
        identity = None if live_chains else (
            checkpoint.get("identity_audit") if getattr(self, "strict_evidence", False)
            else measure("identity_failures", _identity_audit, self.paths)
        )
        identity_failures = identity["failures"] if isinstance(identity, Mapping) else UNKNOWN
        temporal = measure("temporal_violations", _temporal_audit, feature_db)
        temporal_violations = temporal["violations"] if isinstance(temporal, Mapping) else UNKNOWN
        unresolved_pending_work = measure(
            "unresolved_pending_work", _unresolved_pending_snapshots, feature_db,
        )
        duplicate_identities = checkpoint.get("identity_audit", {}).get("duplicate_final_snapshots", UNKNOWN)
        final_lifecycle_state = (_optional_json(self.paths.lifecycle) or {}).get("state")
        replay_status = (_optional_json(self.paths.root / "reports/replay.json") or {}).get("status")

        sampling = getattr(getattr(self, "policy", None), "discard_sample_requests_per_hour", None) is not None
        # Offline admission and sample proofs use immutable campaign stores.
        reference_v2 = getattr(getattr(self, "policy", None), "reference_scheduler", "v1") == "v2"
        journal_proof = sampling or reference_v2 or getattr(getattr(self, "policy", None), "curve_supply_valuation", False)
        roots = (*self.paths.data_roots(), self.paths.root if journal_proof else self.paths.replay_root)
        reference = getattr(self, "reference_outcomes", None) if sampling or reference_v2 else None
        planned = _checkpoint_stores(self.paths, strict_evidence=getattr(self, "strict_evidence", False))
        remembered = {Path(name) for name in set(previously_present) | failed_paths}
        discovered = _cleanup_stores(roots)
        remembered = {path for path in remembered if any(path.is_relative_to(root) for root in roots)}
        databases = {
            _store_identity(path.as_posix()): path
            for path in (*sorted(remembered), *sorted(discovered), *planned)
        }
        rows: dict[str, Any] = {}
        parallel = getattr(getattr(self, "policy", None), "close_integrity_workers", 1) > 1
        if parallel and (not self._pipeline_closed or self._close_writers_alive()
                         or self._market_supervisor_running() is not False
                         or (reference is not None and reference.worker.is_alive())):
            raise RuntimeError("CLOSE_SQLITE_WRITERS_NOT_QUIESCENT")
        ready = {}
        for database in sorted(databases.values()):
            key = str(database)
            try:
                if any(database.is_relative_to(self.paths.prospective_root(chain)) for chain in live_chains):
                    rows[key] = {"error": "STORE_WRITER_STILL_ACTIVE"}
                    continue
                if reference is not None and database in (
                    reference.path, self._gecko_budget_path(),
                ) and reference.worker.is_alive():
                    rows[key] = {"error": "STORE_WRITER_STILL_ACTIVE"}
                    continue
                database = database.resolve()
                key = str(database)
                if key in rows:
                    continue
                if not _sqlite_store_present(database):
                    identity = _store_identity(database.as_posix())
                    if identity in failed_paths:
                        rows[key] = {"error": "MISSING_STORE_WITH_ACTIVE_FAILURE"}
                    elif identity in previously_present:
                        rows[key] = {"error": "MISSING_PREVIOUSLY_PRESENT_STORE"}
                    else:
                        rows[key] = {"status": "ABSENT"}
                    continue
                # Open in read-write mode without creating a new store if the
                # file disappears between the presence check and the open.
                timeout = min(30.0, self._require_close_time())
                with closing(sqlite3.connect(f"{database.as_uri()}?mode=rw", uri=True, timeout=timeout)) as connection:
                    if getattr(self, "_close_deadline", None) is not None:
                        connection.set_progress_handler(lambda: int(self._close_wait(1.0) == 0), 10000)
                    wal = connection.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
                    if not parallel:
                        quick = connection.execute("PRAGMA quick_check").fetchone()[0]
                        integrity = connection.execute("PRAGMA integrity_check").fetchone()[0]
                if parallel:
                    if wal is None or wal[0] != 0:
                        raise RuntimeError("CLOSE_SQLITE_CHECKPOINT_BUSY")
                    ready[database] = list(wal)
                    rows[key] = {"wal_checkpoint": list(wal)}
                    continue
                rows[key] = {
                    "wal_checkpoint": list(wal) if wal is not None else None,
                    "quick_check": quick,
                    "integrity_check": integrity,
                    "wal_present": Path(f"{database}-wal").exists(),
                    "shm_present": Path(f"{database}-shm").exists(),
                }
            except (sqlite3.Error, OSError, RuntimeError) as error:
                self._require_close_time()
                rows[key] = {"error": type(error).__name__}
        if parallel:
            checked, barrier_wall = self._run_close_integrity(ready, "cleanup", allow_pinned_wal=False)
            for path, row in checked.items():
                rows[str(path)].update(row)
        residual = sorted(
            str(item)
            for root in roots
            if root.exists()
            for item in root.rglob("*")
            if (not item.parent.name.endswith(COMPARISON_DIRECTORY_SUFFIX)
                and item.is_file() and item.name.endswith(("-wal", "-shm")))
        )
        writers = self._measure_open_writers(roots)
        orphans = self._measure_orphan_processes()
        integrity_failed = bool(active_failures or diagnostic_errors) or any(
            row.get("status") != "ABSENT"
            and (row.get("quick_check") != "ok" or row.get("integrity_check") != "ok")
            for row in rows.values()
        )
        report = {
            "schema_version": "m3m3-prospective-calibration-cleanup/v2",
            "campaign_id": self.paths.campaign_id,
            "recorded_at_utc": utc_now(),
            "databases": rows,
            "sqlite_integrity_failures": active_failures,
            "sqlite_diagnostic_errors": diagnostic_errors,
            **({"sqlite_integrity_barrier_wall_seconds": barrier_wall} if parallel else {}),
            "reason": "FINAL_SQLITE_INTEGRITY_FAILED" if integrity_failed else None,
            "residual_sidecars": residual,
            # Measured, or the string "UNKNOWN" when it could not be measured;
            # never an assumed 0 / [].  Details in ``process_audit``.
            "open_writers": writers["count"],
            # Raw count of append-only PENDING placeholder rows in the feature
            # evidence store, resolved or not.  It is NOT unresolved work and
            # does not block; see ``unresolved_pending_work``.
            "pending_durable_work": pending_durable_work,
            # PENDING placeholders with no final row for the same
            # acquisition/component (the anti-join the close gate enforces).
            "unresolved_pending_work": unresolved_pending_work,
            "orphan_processes": orphans["processes"],
            "process_audit": {"open_writers": writers, "orphan_processes": orphans},
            "replay_status": replay_status,
            "identity_failures": identity_failures,
            "temporal_violations": temporal_violations,
            "duplicate_identities": duplicate_identities,
            "final_lifecycle_state": final_lifecycle_state,
        }
        _atomic_json(self.paths.root / "reports/final-cleanup.json", report)
        if integrity_failed:
            raise RuntimeError("FINAL_SQLITE_INTEGRITY_FAILED")
        if residual:
            raise RuntimeError("FINAL_SQLITE_SIDECARS_REMAIN")
        return report

    def _run_close_integrity(self, stores, barrier, *, allow_pinned_wal):
        context = self._close_integrity_context
        result = run_close_integrity_v1(
            stores, workers=self.policy.close_integrity_workers,
            cut={**context["cut"], "barrier": barrier}, code=context["code"],
            check_budget=self._require_close_time, allow_pinned_wal=allow_pinned_wal,
            # Keep interrupted snapshot scratch outside cleanup's DB inventory.
            scratch_root=self.paths.repository_root,
        )
        if context["code"] != self._close_code_identity(self._require_close_time):
            raise ValueError("CLOSE_CODE_IDENTITY_MISMATCH")
        return result

    def _close_checkpoint_integrity(self):
        if self._close_writers_alive() or not self._capture_workers_stopped:
            raise RuntimeError("CLOSE_SQLITE_WRITERS_NOT_QUIESCENT")
        self._verified_market_stop((self._close_anchor or {}).get("supervisor"))
        stores = _checkpoint_stores(self.paths, strict_evidence=self.strict_evidence)
        present = [path for path in stores if _sqlite_store_present(path)]
        if present != stores:
            raise RuntimeError("CLOSE_SQLITE_CHECKPOINT_STORE_MISSING")
        # Only the synchronous manager owns the remaining handles to these
        # stores. The reference collector writes to distinct stores.
        rows, wall = self._run_close_integrity(present, "checkpoint", allow_pinned_wal=True)
        if present != [path for path in stores if _sqlite_store_present(path)]:
            raise RuntimeError("CLOSE_SQLITE_STORE_SET_CHANGED")
        return rows, wall

    def _frozen_replay_source_stamps(self):
        stores = set(_checkpoint_stores(self.paths, strict_evidence=self.strict_evidence))
        for bridge in self.bridges.values():
            stores.update((bridge.paths.history_db, bridge.paths.trigger_jsonl, bridge.paths.risk_context_json))
        for chain in getattr(self, "_close_replay_seeds", {}):
            stores.update(path for path in self._rolling_root(chain).rglob("*") if path.is_file())
        if self.policy.curve_supply_valuation:
            stores.add(self.paths.root / REGISTER_FILENAME)
        return {path: store_stamp(path) if _sqlite_store_present(path) else None for path in stores}

    def _market_identity(self) -> dict[str, Any]:
        if self._attached_market is not None:
            return {"pid": self._attached_market.pid,
                    "process_create_time": self._attached_market.create_time()}
        if self.market_process is None:
            raise ValueError("CLOSE_MARKET_IDENTITY_UNVERIFIABLE")
        identity = {
            "pid": self.market_process.pid, "process_create_time": self._market_launch_time,
        }
        if os.name == "nt":
            config = self._market_config()
            self._remember_redirected_market_identity(config)
            if self._redirected_market_identity is not None:
                return self._redirected_market_identity
            # An exited redirect child cannot be inferred from the launcher's PID.
            raw = _optional_json(config.paths.state_file) or {}
            if (raw.get("supervisor_pid"), raw.get("process_create_time")) != (
                identity["pid"], identity["process_create_time"],
            ):
                raise TimeoutError("CLOSE_MARKET_SUPERVISOR_EXIT_PENDING")
        return identity

    def _recover_market_stop(self, expected: Mapping[str, Any], check_budget) -> None:
        config = self._market_config()
        raw = _read_json(config.paths.state_file)
        if (raw["config"] != config.public_payload()
                or (raw["supervisor_pid"], raw["process_create_time"]) !=
                   (expected["pid"], expected["process_create_time"])):
            raise ValueError("CLOSE_MARKET_IDENTITY_UNVERIFIABLE")
        try:
            process = psutil.Process(expected["pid"])
            same_identity = process.create_time() == expected["process_create_time"]
            if raw["state"] == "STOPPED":
                if same_identity:
                    self._wait_for_market_exit(
                        process, config, min(CLOSE_SUPERVISOR_EXIT_MAX_SECONDS, check_budget()),
                        "CLOSE_MARKET_SUPERVISOR_EXIT_PENDING",
                    )
            elif same_identity and _same_process_running(process):
                if process.cmdline()[1:] != self._market_command()[1:]:
                    raise ValueError("CLOSE_MARKET_IDENTITY_UNVERIFIABLE")
                self._attached_market = process
                self._stop_market()
                return
        except psutil.Error as error:
            if not process_disappeared(error, expected["pid"]):
                raise
        self._confirm_market_exit(expected)

    def _verified_market_stop(self, expected: Mapping[str, Any] | None = None) -> dict[str, Any]:
        config = self._market_config()
        raw = _read_json(config.paths.state_file)
        identity = {"pid": raw["supervisor_pid"], "process_create_time": raw["process_create_time"]}
        if expected is None:
            if self.market_process is not None and self.market_process.poll() == 0:
                expected = self._redirected_market_identity or {
                    "pid": self.market_process.pid, "process_create_time": self._market_launch_time,
                }
            elif self._attached_market_stopped:
                expected = {"pid": self._attached_market.pid,
                            "process_create_time": self._attached_market.create_time()}
        workers = {name: row for name, row in raw["workers"].items() if name != "_supervisor"}
        native_workers = {"native", "fusion"}
        if (identity != expected or raw["state"] != "STOPPED"
                or raw["config"] != config.public_payload()
                or set(workers) not in (native_workers, set(WORKER_MODULES))
                or (self.policy.gmgn_mode == "enabled" and set(workers) != set(WORKER_MODULES))
                or (self.policy.gmgn_mode == "disabled" and set(workers) != native_workers)
                or config.paths.lock_file.exists()):
            raise ValueError("CLOSE_MARKET_STOP_UNVERIFIABLE")
        require_stopped_process(identity["pid"], identity["process_create_time"], is_running=_same_process_running)
        for row in workers.values():
            pid = row.get("pid")
            if row["state"] != "STOPPED" or row["last_exit_code"] != 0 or type(pid) is not int or pid <= 0:
                raise ValueError("CLOSE_MARKET_WORKER_STOP_UNVERIFIABLE")
            try:
                if _same_process_running(psutil.Process(pid)):
                    raise ValueError("CLOSE_MARKET_WORKER_STILL_RUNNING")
            except psutil.Error as error:
                if not process_disappeared(error, pid):
                    raise
        return identity

    def _close_code_identity(self, check_budget) -> dict[str, str]:
        root = Path(__file__).resolve().parents[1]
        source = {
            path.relative_to(root).as_posix(): close_input_digest(path, sqlite=False, check_budget=check_budget)
            for path in sorted(root.rglob("*.py"))
        }
        return {"head": _git_head(), "source_digest": canonical_digest(source)}

    def _close_input_digests(self, check_budget) -> dict[str, str]:
        paths = self.paths
        inputs = [
            paths.market_db, paths.feature_root / "feature-evidence.sqlite3",
            paths.feature_root / "source-history.sqlite3", paths.developer_memory_db,
            paths.feature_root / "report.json", self._market_config().paths.state_file,
        ]
        if self.policy.admitted_token_watch is not None:
            inputs.append(paths.admitted_watch_report)
        if self._rolling_path.exists():
            self._require_close_path(self._rolling_path)
            rolling = _read_json(self._rolling_path)
            if rolling["campaign_id"] != paths.campaign_id or not isinstance(rolling["chains"], dict):
                raise ValueError("CLOSE_ROLLING_REPLAY_PROOF_INVALID")
            inputs.append(self._rolling_path)
        for chain in self.chains:
            intake = DurableDecisionIntakeBridgePathsV1.create(paths.intake_root(chain), allow_test_root=True)
            inputs.extend((intake.history_db, intake.state_db, intake.trigger_jsonl, intake.risk_context_json))
        return {
            path.relative_to(paths.repository_root).as_posix(): close_input_digest(
                path, sqlite=path.suffix == ".sqlite3", check_budget=check_budget,
            ) for path in inputs if self._require_close_path(path)
        }

    def _require_close_path(self, path: Path) -> bool:
        if path.resolve() != path or not path.is_relative_to(self.paths.repository_root) or not path.is_file():
            raise ValueError(f"CLOSE_REQUIRED_ARTIFACT_MISSING_OR_REDIRECTED:{path.name}")
        return True

    def _close_checkpoints(self, check_budget) -> tuple[dict[str, str], str]:
        paths = self.paths
        archives = {}
        sequences = set()
        for path in sorted(paths.checkpoint_dir.glob("*.json")):
            self._require_close_path(path)
            check_budget()
            checkpoint = _load_checkpoint(paths, path, strict_io=True)
            if (checkpoint is None or checkpoint["checkpoint_id"] != path.stem
                    or checkpoint.get("publication_seq", 0) in sequences):
                raise ValueError("CLOSE_CHECKPOINT_HISTORY_CONTRADICTORY")
            archives[path.stem] = checkpoint["checkpoint_digest"]
            sequences.add(checkpoint.get("publication_seq", 0))
        self._require_close_path(paths.checkpoint_latest)
        latest = _load_checkpoint(paths, paths.checkpoint_latest, strict_io=True)
        if (latest is None or archives.get(latest["checkpoint_id"]) != latest["checkpoint_digest"]
                or latest.get("sqlite_integrity_failures")):
            raise ValueError("CLOSE_CHECKPOINT_LATEST_UNVERIFIABLE")
        return archives, latest["checkpoint_id"]

    def _verify_close_frontiers(self, frontiers, boundary, check_budget) -> None:
        for chain in self.chains:
            check_budget()
            intake = DurableDecisionIntakeBridgePathsV1.create(self.paths.intake_root(chain), allow_test_root=True)
            snapshot = _JsonlTriggerSourceV1(intake.trigger_jsonl).read_consistent_snapshot()
            frontier = snapshot.frontier
            triggers = tuple(sorted(trigger.trigger_id for trigger in snapshot.triggers))
            sealed = frontiers[chain]
            if (frontier is None or frontier["trigger_ids"] != triggers
                    or len(set(triggers)) != len(triggers)
                    or max((trigger.evaluated_at_utc for trigger in snapshot.triggers), default=boundary) > boundary
                    or frontier["closed_through_utc"] != boundary
                    or len(triggers) != frontier["durable_trigger_count"]
                    or len(triggers) != sealed["after_count"]
                    or frontier["generation"] != sealed["generation"]
                    or sealed["boundary_utc"] != boundary or sealed["source_admissions"] != 0
                    or frontier["identity_digest"] != sealed["identity_digest"]
                    or frontier["identity_digest"] != canonical_digest({"identities": triggers})):
                raise ValueError(f"CLOSE_FRONTIER_MISMATCH:{chain}")

    def _close_ledger_anchors(self, check_budget, sealed=None) -> dict[str, tuple[int, str]]:
        anchors = {}
        for chain in self.chains:
            check_budget()
            path = self.paths.runtime_root(chain) / "ledger" / "shadow-decisions.sqlite3"
            self._require_close_path(path)
            with closing(ShadowDecisionLedgerReaderV1(path)) as ledger:
                anchors[chain] = ledger.head_position()
                if sealed is None:
                    continue
                verification = ledger.verify()
                if verification.status.value != "VALID":
                    raise ValueError(f"CLOSE_LEDGER_INVALID:{chain}")
                if anchors[chain] != tuple(sealed[chain]):
                    raise ValueError(f"CLOSE_LEDGER_HEAD_MISMATCH:{chain}")
        return anchors

    def _write_stop_seal(self, boundary, frontiers, check_budget, *, drain=None) -> None:
        if self.paths.stop_seal.exists() or self.paths.stop_seal.is_symlink():
            raise ValueError("CLOSE_STOP_SEAL_ALREADY_EXISTS")
        if (not drain or not drain["blocking_total_complete"] or drain["blocking_total"] != 0
                or drain["boundary_utc"] != boundary or drain["frozen_frontiers"] != frontiers):
            raise ValueError("CLOSE_STOP_SEAL_BLOCKING_WORK")
        proof = {"blocking_by_component": drain["blocking_by_component"], "capture": drain["capture"]}
        _require_zero_drain_proof(proof, self.chains)
        anchor = self._close_anchor
        supervisor = self._verified_market_stop(anchor["supervisor"])
        code = self._close_code_identity(check_budget)
        if code["head"] != self.contract["code_head"]:
            raise ValueError("CLOSE_CODE_IDENTITY_MISMATCH")
        self._verify_close_frontiers(frontiers, boundary, check_budget)
        if self.chains != CHAINS:
            for path in _checkpoint_stores(self.paths, strict_evidence=self.strict_evidence):
                self._require_close_path(path)
        for bridge in self.bridges.values():
            bridge.publish_exports(evaluated_at_utc=boundary)
        self._refresh_full_evidence_report()
        archives, latest = self._close_checkpoints(check_budget)
        if latest != _read_json(self.paths.lifecycle)["last_checkpoint_id"]:
            raise ValueError("CLOSE_CHECKPOINT_LIFECYCLE_MISMATCH")
        ledger_anchors = self._close_ledger_anchors(check_budget)
        if any(ledger_anchors[chain] != (
            drain["capture"][chain]["ledger_head_sequence"], drain["capture"][chain]["ledger_head_hash"],
        ) for chain in self.chains):
            raise ValueError("CLOSE_CAPTURE_LEDGER_HEAD_CHANGED")
        seal = {
            "schema_version": CLOSE_SEAL_SCHEMA, "campaign_id": self.paths.campaign_id,
            "campaign_path": str(self.paths.root), "contract_digest": self.contract["contract_digest"],
            "cutoff_utc": boundary, "code": code, "supervisor": supervisor,
            "frontiers": frontiers, "input_digests": self._close_input_digests(check_budget),
            "checkpoints": archives, "checkpoint_id": latest,
            "ledger_anchors": ledger_anchors,
            "drain_proof": proof,
            **({"evidence_prefix_heads": sealed_evidence_heads_v1(
                _read_json(self.paths.root / "reports/evidence-prefix.json"),
            )} if getattr(self, "strict_evidence", False) else {}),
        }
        check_budget()
        seal["seal_digest"] = canonical_digest(seal)
        _atomic_json(self.paths.stop_seal, seal)
        self._stop_seal = seal
        _finalization_transition(self.paths, "OUTCOME_RECONCILE_STARTED", stop_seal_digest=seal["seal_digest"])

    def _request_close(self, close_reasons: list[str]) -> None:
        self._start_close_budget()
        self._close_anchor = {
            "contract_digest": self.contract["contract_digest"],
            "supervisor": self._market_identity(), "cutoff_utc": None,
        }
        _finalization_transition(
            self.paths, "STOP_REQUESTED", close_protocol=CLOSE_INTENT_PROTOCOL,
            close_attempt=1, close_reason_codes=close_reasons, stop_anchor=self._close_anchor,
        )

    def _drain_pipeline(self, max_cycles: int = 256, timeout_seconds: float = 300.0) -> dict[str, Any]:
        """Drain the stop-barrier prefix without admitting any new evidence.

        The final drain must never call the acquirer: doing so makes its own
        backlog grow after STOP_REQUESTED.  Publish the frozen source-history
        prefix once, then drain only runtime/capture work until progress stops
        or the exact anti-joins close.
        """
        if max_cycles < 1 or timeout_seconds <= 0:
            raise ValueError("invalid final drain bounds")
        deadline = time.monotonic() + timeout_seconds

        def check_budget() -> float:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("FINAL_DRAIN_TIMEOUT")
            return remaining

        # Workers stay held until _close_pipeline stops them.
        for worker in self.capture_workers.values():
            worker.hold(timeout_seconds=min(CAPTURE_WORKER_HOLD_TIMEOUT_SECONDS, check_budget()))
        seal = getattr(self, "_stop_seal", None)
        anchor = getattr(self, "_close_anchor", None)
        recorded_cutoff = (seal or anchor or {}).get("cutoff_utc")
        boundary = recorded_cutoff or utc_now()
        if recorded_cutoff is None:
            if self._clock_behind(boundary, include_capture=True):
                raise TimeoutError("CAPTURE_CLOCK_CATCHUP_TIMEOUT")
            if anchor is not None:
                anchor["cutoff_utc"] = boundary
                _finalization_transition(self.paths, "DRAIN_STARTED", stop_anchor=anchor)
        if (reference := getattr(self, "reference_outcomes", None)) is not None:
            reference.close_cutoff = canonical_utc(boundary)
        if not seal:
            self._write_admitted_watch_report(freeze=True)
        # STOP_REQUESTED has already closed campaign admission.  Freeze only
        # triggers that the bridge durably accepted before that barrier; do
        # not rescan mutable sources or create new decision/evidence work.
        frozen_frontiers = seal["frontiers"] if seal else {
            chain: self.bridges[chain].freeze_existing_publication_frontier(
                evaluated_at_utc=boundary,
            ) for chain in self.chains
        }
        self._drain_abandoned = threading.Event()
        self._drain_deadline = deadline if seal or anchor else None
        stagnant = 0
        previous_runtime: int | None = None
        previous_capture: tuple[int, int] | None = None
        capture_heads: dict[str, tuple[int, str]] = {}
        frozen_intake = tuple(
            _table_count(
                self.paths.intake_root(chain) / "bridge-state.sqlite3",
                "decision_intake_trigger_v1",
            ) for chain in self.chains
        )
        latest: dict[str, Any] = {}
        strict_evidence = getattr(self, "strict_evidence", False)
        self._close_main_thread_runtimes_for_parallel_drain()
        commands = {chain: Queue() for chain in self.chains}
        results: Queue = Queue()
        futures = {chain: Future() for chain in self.chains}

        def run_session(chain: str) -> None:
            try:
                self._worker_owned_runtime_session(
                    chain, boundary=boundary, commands=commands[chain], results=results,
                )
            except BaseException as error:
                futures[chain].set_exception(error)
            else:
                futures[chain].set_result(None)

        self._drain_threads = {
            chain: threading.Thread(target=run_session, args=(chain,), daemon=True,
                                    name=f"m3m3-final-drain-{chain}")
            for chain in self.chains
        }
        for thread in self._drain_threads.values():
            thread.start()
        converged = False
        try:
            for cycle in range(1, max_cycles + 1):
                if time.monotonic() >= deadline:
                    raise TimeoutError("FINAL_DRAIN_TIMEOUT")
                iteration_started = time.monotonic()
                for chain in self.chains:
                    commands[chain].put((cycle, cycle == 1))
                received: dict[str, dict[str, Any]] = {}
                while len(received) < len(self.chains):
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise TimeoutError("FINAL_DRAIN_TIMEOUT")
                    try:
                        result = results.get(timeout=remaining)
                    except Empty as error:
                        raise TimeoutError("FINAL_DRAIN_TIMEOUT") from error
                    if result["kind"] != "cycle":
                        failure = result.get("error")
                        if isinstance(failure, BaseException):
                            raise failure
                        raise RuntimeError(
                            f"FINAL_DRAIN_WORKER_FAILED:{result.get('chain')}:"
                            f"{result.get('exception_type')}:{result.get('message')}"
                        )
                    if int(result["iteration"]) != cycle:
                        raise RuntimeError("FINAL_DRAIN_WORKER_ITERATION_MISMATCH")
                    chain = str(result["chain"])
                    if chain not in self.chains or chain in received:
                        raise RuntimeError("FINAL_DRAIN_WORKER_RESULT_MISMATCH")
                    received[chain] = result
                runtime = {
                    chain: dict(received[chain]["runtime"]) for chain in self.chains
                }
                intake = tuple(
                    _table_count(
                        self.paths.intake_root(chain) / "bridge-state.sqlite3",
                        "decision_intake_trigger_v1",
                    ) for chain in self.chains
                )
                if intake != frozen_intake:
                    raise RuntimeError("FINAL_DRAIN_ADMISSION_AFTER_STOP")
                identity = (
                    _strict_identity_checkpoint(self.paths, check_budget=check_budget, close=True)
                    if strict_evidence else _identity_audit(self.paths)
                )
                runtime_pending = sum(row["pending"] for row in runtime.values())
                runtime_failed = sum(row["failed"] for row in runtime.values())
                ledger_pending = sum(row["ledger_pending"] for row in runtime.values())
                blocking_by_component = {
                    "identity": int(identity["failures"]),
                    "runtime_pending": runtime_pending,
                    "runtime_failed": runtime_failed,
                    "ledger_pending": ledger_pending,
                }
                runtime_blocking = sum(blocking_by_component.values())
                if strict_evidence:
                    # Capture can add outcome rows while the frozen runtime prefix drains.
                    runtime_blocking -= blocking_by_component["identity"]
                if previous_runtime is not None and runtime_blocking > previous_runtime:
                    raise RuntimeError("FINAL_DRAIN_BLOCKING_BACKLOG_INCREASED")
                terminalized = sum(
                    int(row.get("terminalized", 0)) for row in runtime.values()
                )
                attempted = sum(
                    int(row.get("attempted", 0)) for row in runtime.values()
                )
                runtime_before = (runtime_blocking + terminalized
                                  if previous_runtime is None else previous_runtime)
                iteration_duration = max(0.0, time.monotonic() - iteration_started)
                per_chain = {
                    chain: {
                        "blocking_before": int(runtime[chain].get(
                            "blocking_before",
                            int(runtime[chain].get("pending", 0))
                            + int(runtime[chain].get("terminalized", 0)),
                        )),
                        "attempted": int(runtime[chain].get("attempted", 0)),
                        "terminalized": int(runtime[chain].get("terminalized", 0)),
                        "blocking_failures_by_code": runtime[chain].get(
                            "blocking_failures_by_code", UNKNOWN if runtime[chain]["failed"] else {},
                        ),
                        **({"expired": int(runtime[chain].get("expired", 0)),
                            "expired_this_cycle": int(runtime[chain].get("expired_this_cycle", 0))}
                           if self.policy.signal_validity_seconds is not None else {}),
                        **({"runtime_queue": runtime[chain]["runtime_queue"].get(
                            chain, empty_runtime_queue_metrics_v1(self.policy.max_runtime_queued_triggers),
                        )} if self.policy.max_runtime_queued_triggers is not None else {}),
                        "blocking_after": (
                            int(runtime[chain].get("pending", 0))
                            + int(runtime[chain].get("failed", 0))
                            + int(runtime[chain].get("ledger_pending", 0))
                        ),
                        "duration_seconds": round(
                            float(received[chain]["duration_seconds"]), 6,
                        ),
                        "owner_thread": int(received[chain]["owner_thread"]),
                    }
                    for chain in self.chains
                }
                outcome_error = None
                capture = {}
                capture_completed = 0
                future_outcomes = UNKNOWN
                open_windows = UNKNOWN
                if cycle == 1:
                    try:
                        _outcome_health(self.paths)
                    except (OSError, sqlite3.Error) as error:
                        outcome_error = error
                if not runtime_blocking and not identity["failures"] and outcome_error is None:
                    for chain in self.chains:
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            raise TimeoutError("FINAL_DRAIN_TIMEOUT")
                        payload = self.capture_workers[chain].sync(
                            boundary, force_dataset=self.policy.in_campaign_dataset_builds,
                            timeout_seconds=min(CAPTURE_WORKER_SYNC_TIMEOUT_SECONDS, remaining),
                            deadline_monotonic=deadline, closing=True,
                        )
                        if payload.get("deadline_reached") or time.monotonic() >= deadline:
                            raise TimeoutError("FINAL_DRAIN_TIMEOUT")
                        capture_completed += sum(payload.get(key, 0) for key in (
                            "decisions_discovered_this_cycle", "reconciled_this_cycle", "outcomes_recorded_this_cycle",
                        ))
                        counts = payload["close_work"]
                        head = (counts["ledger_head_sequence"], counts["ledger_head_hash"])
                        if capture_heads.setdefault(chain, head) != head:
                            raise RuntimeError("FINAL_DRAIN_LEDGER_HEAD_CHANGED")
                        capture[chain] = counts
                    blocking_by_component.update({
                        "capture_undiscovered": sum(row["undiscovered"] for row in capture.values()),
                        "capture_due": sum(row["due"] for row in capture.values()),
                        "capture_failed": sum(row["failed"] for row in capture.values()),
                    })
                    future_outcomes = sum(row["future_horizons"] for row in capture.values())
                    open_windows = sum(row["open_evidence_windows"] for row in capture.values())
                    if strict_evidence:
                        identity = _strict_identity_checkpoint(self.paths, check_budget=check_budget, close=True)
                        blocking_by_component["identity"] = identity["failures"]
                capture_measure = (
                    (blocking_by_component["capture_undiscovered"],
                     blocking_by_component["capture_due"] + blocking_by_component["capture_failed"])
                    if capture else None
                )
                blocking_total = sum(blocking_by_component.values()) if outcome_error is None else UNKNOWN
                blocking_before = runtime_before + sum(previous_capture or ())
                completed_delta = max(0, runtime_before - runtime_blocking)
                if capture_measure is not None and previous_capture is not None:
                    completed_delta += sum(max(0, before - after)
                                           for before, after in zip(previous_capture, capture_measure))
                capture_progress = (capture_completed > 0 if previous_capture is None else
                                    capture_measure is not None and capture_measure < previous_capture)
                made_progress = runtime_before > runtime_blocking or capture_progress or (
                    strict_evidence and identity["status"] == "PENDING" and (
                        not latest or identity["failures"] < latest["identity"]["failures"] or any(
                            row["cursor"].get("position", 0) >
                            latest["identity"]["streams"][key]["cursor"].get("position", 0)
                            for key, row in identity["streams"].items()
                        ) or identity["graph"] != latest["identity"]["graph"]
                    )
                )
                stagnant = 0 if made_progress or previous_runtime is None else stagnant + 1
                progress = {
                    "schema_version": "m3m3-prospective-calibration-drain-progress/v4",
                    "campaign_id": self.paths.campaign_id, "boundary_utc": boundary,
                    "iteration": cycle, "timestamp_utc": utc_now(),
                    "admission_closed": True,
                    "admitted_delta": sum(intake) - sum(frozen_intake),
                    "blocking_before": blocking_before,
                    "blocking_total": blocking_total,
                    "blocking_after": blocking_total,
                    "nonblocking_total": future_outcomes + open_windows if capture else UNKNOWN,
                    "completed_delta": completed_delta,
                    "attempted": attempted,
                    "terminalized": terminalized,
                    "throughput_per_second": (
                        0.0 if iteration_duration <= 0 else
                        round(terminalized / iteration_duration, 6)
                    ),
                    "iteration_duration_seconds": round(iteration_duration, 6),
                    "per_chain": per_chain,
                    "provider_activity": {
                        "requests_started_delta": 0,
                        "requests_in_flight": 0,
                        "failures_delta": 0,
                        "note": "FINAL_DRAIN_USES_DURABLE_LOCAL_INPUTS_ONLY",
                    },
                    "frozen_frontiers": frozen_frontiers,
                    "oldest_blocking_age_seconds": max(
                        (row["oldest_pending_age_seconds"] for row in runtime.values()), default=0.0,
                    ),
                    "blocking_by_component": blocking_by_component,
                    "nonblocking_by_component": {
                        "future_outcomes": future_outcomes,
                        "open_evidence_windows": open_windows,
                    },
                    "capture": capture or UNKNOWN,
                    "capture_completed_this_cycle": capture_completed if capture else UNKNOWN,
                    "blocking_total_complete": bool(capture),
                    "progress_made": made_progress,
                    "no_progress_iterations": stagnant,
                    "no_progress_reason": (
                        None if made_progress else
                        "BLOCKING_SET_UNCHANGED_AFTER_BOUNDED_BATCH"
                    ),
                    "runtime": runtime,
                    "identity": identity,
                }
                _append_jsonl(self.paths.root / "reports/drain-progress.jsonl", progress)
                latest = progress
                if outcome_error is not None:
                    raise outcome_error
                previous_runtime = runtime_blocking
                if not strict_evidence or capture_measure is not None:
                    previous_capture = capture_measure
                if capture and blocking_total == 0:
                    converged = True
                    break
                if stagnant >= 3:
                    raise RuntimeError("FINAL_DRAIN_NO_PROGRESS")
            if not converged:
                raise RuntimeError("FINAL_DRAIN_CYCLE_LIMIT")
            for chain in self.chains:
                commands[chain].put(None)
            for future in futures.values():
                try:
                    future.result(timeout=check_budget())
                except TimeoutError as error:
                    raise TimeoutError("FINAL_DRAIN_TIMEOUT") from error
        except BaseException as error:
            self._drain_abandoned.set()
            for chain in self.chains:
                commands[chain].put(None)
            _atomic_json(self.paths.root / "reports/final-drain-timeout.json", {
                "schema_version": "m3m3-prospective-calibration-final-drain-timeout/v1",
                "campaign_id": self.paths.campaign_id,
                "recorded_at_utc": utc_now(),
                "exception_type": type(error).__name__, "message": str(error),
                "admission_closed": True, "last_progress": latest,
                "runtime_workers_abandoned": [chain for chain, future in futures.items() if not future.done()],
            })
            raise
        self._reopen_main_thread_runtimes_after_parallel_drain()
        return latest

    def _start_close_budget(self, *, new_attempt: bool = False) -> None:
        if new_attempt or getattr(self, "_close_deadline", None) is None:
            started = time.monotonic()
            self._close_deadline = started + self.policy.finalization_timeout_seconds
            self._close_started = (started, utc_now())
        if rotation := getattr(self, "_live_integrity", None):
            rotation.stop()

    def _close_wait(self, limit: float) -> float:
        deadline = getattr(self, "_close_deadline", None)
        return limit if deadline is None else max(0.0, min(limit, deadline - time.monotonic()))

    def _require_close_time(self, *, reserve_seconds: float = 0.0) -> float:
        available = self._close_wait(float("inf")) - reserve_seconds
        if available <= 0:
            raise TimeoutError("STOPPING_TIMEOUT")
        return available

    def _run_finalization(self, close_reasons: list[str]) -> dict[str, Any]:
        """Execute every terminal phase with durable, fail-closed progress."""
        self._start_close_budget()
        started, budget_started_at = self._close_started
        budget = self.policy.finalization_timeout_seconds
        # Reserve is deliberately inside the global bound.  Replay may not
        # consume the time needed for mandatory SQLite cleanup and reporting.
        cleanup_report_reserve = (certification.CLEANUP_FLOOR_SECONDS if self.policy.close_certification
                                  else min(60.0, max(5.0, budget * 0.1)))
        budget_path = self.paths.root / "reports/finalization-budget.json"
        budget_report: dict[str, Any] = {
            "schema_version": "m3m3-prospective-calibration-finalization-budget/v1",
            "campaign_id": self.paths.campaign_id,
            "status": "RUNNING",
            "global_budget_seconds": budget,
            "replay_tail_budget_seconds": self.policy.replay_timeout_seconds,
            "close_integrity_workers": self.policy.close_integrity_workers,
            "cleanup_report_reserve_seconds": cleanup_report_reserve,
            "started_at_utc": budget_started_at,
            "deadline_utc": (
                parse_utc(budget_started_at) + timedelta(seconds=budget)
            ).isoformat(timespec="microseconds").replace("+00:00", "Z"),
            "current_phase": None,
            "phases": [],
        }

        def elapsed() -> float:
            return max(0.0, time.monotonic() - started)

        def publish_budget() -> None:
            now_elapsed = elapsed()
            budget_report["elapsed_seconds"] = round(now_elapsed, 6)
            budget_report["remaining_seconds"] = round(budget - now_elapsed, 6)
            if self.policy.close_certification and budget_report["status"] == "COMPLETE":
                budget_report["margin_seconds"] = budget_report["remaining_seconds"]
            budget_report["updated_at_utc"] = utc_now()
            _atomic_json(budget_path, budget_report)

        def phase_started(name: str, **metadata: Any) -> None:
            budget_report["current_phase"] = name
            budget_report["phases"].append({
                "phase": name,
                "status": "RUNNING",
                "started_at_utc": utc_now(),
                "started_elapsed_seconds": round(elapsed(), 6),
                "remaining_before_seconds": round(budget - elapsed(), 6),
                **metadata,
            })
            publish_budget()

        def phase_complete(name: str, **metadata: Any) -> None:
            row = budget_report["phases"][-1]
            if row.get("phase") != name or row.get("status") != "RUNNING":
                raise RuntimeError(f"FINALIZATION_BUDGET_PHASE_MISMATCH:{name}")
            row.update({
                "status": "COMPLETE",
                "completed_at_utc": utc_now(),
                "completed_elapsed_seconds": round(elapsed(), 6),
                "elapsed_seconds": round(elapsed() - float(row["started_elapsed_seconds"]), 6),
                "remaining_after_seconds": round(budget - elapsed(), 6),
                **metadata,
            })
            publish_budget()

        remaining = self._require_close_time

        def replay_time():
            # Losing the estimate disqualifies certification. Even then the
            # replay tail may spend only the surplus above the cleanup floor.
            if not self.policy.close_certification:
                return remaining(reserve_seconds=cleanup_report_reserve)
            available = remaining()
            if available <= cleanup_report_reserve:
                budget_report["reserve_failure"] = certification.RESERVE_UNAVAILABLE
                return max(0.0, available - certification.CLEANUP_FLOOR_SECONDS)
            return available - cleanup_report_reserve

        publish_budget()
        try:
            phase_started("DRAIN")
            _finalization_transition(self.paths, "DRAIN_STARTED")
            if self._clock_behind(utc_now(), include_capture=True):
                remaining(reserve_seconds=cleanup_report_reserve)
                close_clock_deadline = self._close_deadline - cleanup_report_reserve
                clock_deadline = min(time.monotonic() + FINAL_CLOCK_CATCHUP_MAX_SECONDS, close_clock_deadline)
                try:
                    self._wait_for_clock(clock_deadline)
                except RuntimeError as error:
                    if str(error) == "CLOCK_ROLLBACK_EXCEEDED_BOUND":
                        remaining(reserve_seconds=cleanup_report_reserve)
                    raise
            if getattr(self, "_startup_interrupted", False):
                # Close the existing prefix without running the first
                # acquisition cycle or starting periodic capture.
                self._reopen_main_thread_runtimes_after_parallel_drain()
                for chain in self.chains:
                    self._open_capture_worker(chain, periodic=False, timeout_seconds=min(
                        CAPTURE_WORKER_START_TIMEOUT_SECONDS, remaining(),
                    ))
                self._write_evidence_report(full=True)
            try:
                drain = self._drain_pipeline(timeout_seconds=min(300.0, remaining()))
            except (sqlite3.Error, OSError, CaptureWorkerFailedV1) as error:
                cause = error.__cause__ if isinstance(error, CaptureWorkerFailedV1) else error
                if isinstance(cause, (sqlite3.Error, OSError)) and not isinstance(cause, TimeoutError):
                    _atomic_json(self.paths.root / "reports/final-cleanup.json", {
                        "schema_version": "m3m3-prospective-calibration-cleanup/v2",
                        "campaign_id": self.paths.campaign_id,
                        "recorded_at_utc": utc_now(),
                        "reason": "FINAL_DRAIN_SQLITE_FAILED",
                        "sqlite_diagnostic_errors": {"final_drain": type(cause).__name__},
                        "error": {"exception_type": type(cause).__name__, "message": str(cause)},
                    })
                raise
            seal = getattr(self, "_stop_seal", None)
            if seal:
                if drain["capture"] != seal["drain_proof"]["capture"]:
                    raise ValueError("CLOSE_CAPTURE_PROOF_CHANGED")
                budget_report["stop_seal_digest"] = seal["seal_digest"]
            _finalization_transition(self.paths, "DRAIN_COMPLETE")
            remaining()
            phase_complete("DRAIN")

            phase_started("OUTCOME_RECONCILE")
            _finalization_transition(self.paths, "OUTCOME_RECONCILE_STARTED")
            # The drain has held the workers and sealed their ledger/outcome
            # frontiers. Retire the capture writers before the serial SQLite
            # sweep, stop seal, and admission replay can spend the close budget.
            stop_started = time.monotonic()
            phase = budget_report["phases"][-1]
            phase["capture_stop"] = capture_stop = {}
            try:
                self._stop_capture_workers(clean=True, progress=capture_stop)
            finally:
                phase["capture_stop_elapsed_seconds"] = round(time.monotonic() - stop_started, 6)
                publish_budget()
            parallel = self.policy.close_integrity_workers > 1
            if parallel:
                code = self._close_code_identity(remaining)
                if code["head"] != self.contract["code_head"]:
                    raise ValueError("CLOSE_CODE_IDENTITY_MISMATCH")
                self._close_integrity_context = {
                    "code": code, "cut": {
                        "contract_digest": self.contract["contract_digest"],
                        "campaign_id": self.paths.campaign_id,
                        "cutoff_utc": drain["boundary_utc"],
                        "frontiers_digest": canonical_digest(drain["frozen_frontiers"]),
                        "capture_digest": canonical_digest(drain["capture"]),
                    },
                }
            final = (_load_checkpoint_reference(self.paths, seal["checkpoint_id"])
                     if seal else self._checkpoint(full_audit=True, **(
                         {"check_evidence_budget": remaining} if getattr(self, "strict_evidence", False) else {}
                     ), **({"close_integrity": self._close_checkpoint_integrity} if parallel else {})))
            integrity_work = final.get("sqlite_integrity_barrier_wall_seconds")
            if parallel and seal:
                checked, integrity_work = self._close_checkpoint_integrity()
                _atomic_json(self.paths.root / "reports/retry-checkpoint-integrity.json", {
                    "wall_seconds": integrity_work, "stores": {str(path): row for path, row in checked.items()},
                })
            if final.get("sqlite_integrity_failures"):
                try:
                    self._close_pipeline(clean=False)
                except Exception as error:
                    _atomic_json(self.paths.root / "reports/final-cleanup.json", {
                        "schema_version": "m3m3-prospective-calibration-cleanup/v2",
                        "campaign_id": self.paths.campaign_id,
                        "recorded_at_utc": utc_now(),
                        "reason": "FINAL_SQLITE_INTEGRITY_FAILED",
                        "sqlite_integrity_failures": final["sqlite_integrity_failures"],
                        "sqlite_diagnostic_errors": {"quiesce": type(error).__name__},
                    })
                    raise RuntimeError("FINAL_SQLITE_INTEGRITY_FAILED") from error
                self._final_sqlite_cleanup(final_checkpoint=final)
                raise RuntimeError("FINAL_SQLITE_INTEGRITY_FAILED")
            # The final report.json must carry an exact, current replay block.
            if not seal and not getattr(self, "_close_anchor", None):
                self._refresh_full_evidence_report()
            pending = final["durable_counts"]["feature_snapshots_pending"]
            if pending == UNKNOWN:
                raise RuntimeError("PENDING_EVIDENCE_UNMEASURABLE")
            if pending:
                raise RuntimeError("PENDING_EVIDENCE_REMAINS")
            if final["temporal_audit"]["violations"]:
                raise RuntimeError("TEMPORAL_INTEGRITY_VIOLATION")
            if final["identity_audit"]["failures"]:
                raise RuntimeError("IDENTITY_CONTINUITY_MISMATCH")
            evidence_heads = sealed_evidence_heads_v1(final["identity_audit"]) if getattr(self, "strict_evidence", False) else None
            duplicate_finals = final["identity_audit"]["duplicate_final_snapshots"]
            if duplicate_finals == UNKNOWN:
                raise RuntimeError("DUPLICATE_FINALS_UNMEASURABLE")
            if duplicate_finals:
                raise RuntimeError("DUPLICATE_FINAL_SNAPSHOT")
            if not seal and getattr(self, "_close_anchor", None):
                self._write_stop_seal(drain["boundary_utc"], drain["frozen_frontiers"], remaining, drain=drain)
                seal = self._stop_seal
                budget_report["stop_seal_digest"] = seal["seal_digest"]
            if integrity_work is None:
                integrity_work = sum(final.get("sqlite_integrity_elapsed_seconds", {}).values())
            if self.policy.close_certification:
                estimate = _cleanup_estimate(self.paths, integrity_work)
                budget_report["cleanup_estimate"] = estimate
                integrity_work = certification.estimated_reserve(estimate)
            if integrity_work > cleanup_report_reserve:
                # Cleanup repeats the full SQLite checks on the closed stores.
                # The earlier sweep gives a workload measurement for this run.
                cleanup_report_reserve = float(ceil(integrity_work))
                budget_report["cleanup_report_reserve_seconds"] = cleanup_report_reserve
            _finalization_transition(self.paths, "OUTCOME_RECONCILE_COMPLETE")
            remaining()
            phase_complete("OUTCOME_RECONCILE")

            phase_started("FREEZE_AND_QUIESCE")
            if parallel or self.policy.close_reuse_rolling_proofs:
                recorded = self._rolling_state()["chains"]
                budget_report["phases"][-1]["recorded_prefix_backlog"] = {
                    chain: {
                        "recorded_decision_prefix": recorded.get(chain, {}).get("verified_sequence", 0),
                        "recorded_signal_prefix": recorded.get(chain, {}).get("verified_position", 0),
                        "final_decisions": runtime.ledger.entries_total,
                        "future_horizons": drain["capture"][chain]["future_horizons"],
                    }
                    for chain, runtime in self.runtimes.items()
                }
            if self.admission_profiles and not seal:
                for chain in self.admission_profiles:
                    self.bridges[chain].publish_exports()
            tail_started = time.monotonic()
            try:
                snapshots, source_heads = self._freeze_replay_tails(
                    **({"check_budget": remaining}
                       if self.admission_profiles or self.policy.close_reuse_rolling_proofs else {}),
                )
            finally:
                budget_report["phases"][-1]["replay_tail_freeze_seconds"] = round(time.monotonic() - tail_started, 6)
                publish_budget()
            if seal and any(
                source_heads[chain]["sequence"] != drain["capture"][chain]["ledger_head_sequence"]
                or (source_heads[chain]["sequence"]
                    and source_heads[chain]["entry_hash"] != drain["capture"][chain]["ledger_head_hash"])
                for chain in self.chains
            ):
                raise RuntimeError("CLOSE_CAPTURE_REPLAY_HEAD_MISMATCH")
            rolling = self._rolling_state()
            # Source writers must be quiescent before replay opens any SQLite reader.
            if self.policy.close_certification:
                self._cleanup_reserve = cleanup_report_reserve
                self._sample_budget = budget_report["phases"][-1]["discard_sample"] = {}
            self._close_pipeline(clean=True)
            guard_sources = parallel or self.policy.close_reuse_rolling_proofs
            frozen_stamps = self._frozen_replay_source_stamps() if guard_sources else None
            _finalization_transition(
                self.paths, "REPLAY_STARTED", mutable_writers_quiesced=True,
                source_snapshot_digests={chain: value.digest for chain, value in snapshots.items()},
            )
            phase_complete("FREEZE_AND_QUIESCE", snapshot_count=len(snapshots))

            replay_budget = min(
                self.policy.replay_timeout_seconds,
                replay_time(),
            )
            phase_started(
                "REPLAY", allocated_seconds=round(replay_budget, 6),
                configured_tail_budget_seconds=self.policy.replay_timeout_seconds,
                prefix_backlog={
                    chain: {
                        "verified_decisions": rolling["chains"].get(chain, {}).get("verified_sequence", 0),
                        "verified_signals": rolling["chains"].get(chain, {}).get("verified_position", 0),
                        "final_decisions": source_heads[chain]["sequence"],
                        "tail_signals": len(snapshot.triggers),
                        "tail_decisions": len(snapshot.expected_rows),
                        **source_heads[chain].get("proof_reuse", {}),
                    }
                    for chain, snapshot in snapshots.items() if chain in source_heads
                    and isinstance(snapshot, ShadowDecisionReplaySnapshotV1)
                },
            )
            if self.policy.close_certification:
                # The durable REPLAY phase write can itself consume the surplus.
                replay_budget = min(replay_budget, replay_time())
                budget_report["phases"][-1]["allocated_seconds"] = round(replay_budget, 6)
            replay_status = "SKIPPED"
            replay = {}
            if replay_budget:
                try:
                    replay = self._replay(snapshots, timeout_seconds=replay_budget, incremental=True)
                    replay_status = "MATCH"
                except TimeoutError as exc:
                    # Only the cleanup floor cutting short a replay is a
                    # certification failure. Preserve unrelated replay errors.
                    if (not self.policy.close_certification or str(exc) != "REPLAY_TIMEOUT"
                            or replay_budget >= self.policy.replay_timeout_seconds
                            or remaining() > certification.CLEANUP_FLOOR_SECONDS):
                        raise
                    replay_status = "TIMED_OUT"
            if frozen_stamps is not None and self._frozen_replay_source_stamps() != frozen_stamps:
                raise RuntimeError("CLOSE_REPLAY_SOURCE_CHANGED_AFTER_FREEZE")
            if replay_status == "MATCH":
                if self.chains != CHAINS and replay.keys() != set(self.chains):
                    raise RuntimeError("CAMPAIGN_REPLAY_SCOPE_INCOMPLETE")
                if self.admission_profiles.keys() - replay.keys():
                    raise RuntimeError("ADMISSION_REPLAY_CHAIN_MISSING")
            for chain, value in replay.items():
                if chain not in source_heads:
                    continue
                if "admission" in source_heads[chain]:
                    value["admission"] = source_heads[chain]["admission"]
                # The tail closes the chain only if the replayed head is the source head.
                record = rolling["chains"].get(chain, {})
                replayed_hash = value["head_entry_hash"] or record.get("head_entry_hash")
                value["rolling_segments"] = int(record.get("segments", 0))
                if (value["head_sequence"], replayed_hash) != (
                    source_heads[chain]["sequence"], source_heads[chain]["entry_hash"],
                ):
                    value["status"] = "DIVERGED"
                    value["head_mismatch"] = True
                if self.policy.verified_dispositions_enabled:
                    value["head_entry_hash"] = replayed_hash
                    if self._signal_prefix(value) != self._signal_prefix(source_heads[chain]):
                        value["status"] = "DIVERGED"
                        value["signal_prefix_mismatch"] = True
                    if self.policy.signal_validity_seconds is not None:
                        value["source_expired_count"] = source_heads[chain]["expired_count"]
                    if self.policy.max_runtime_queued_triggers is not None:
                        value["source_not_admitted_load"] = source_heads[chain]["not_admitted_load"]
                        metrics = final["durable_counts"]["runtime_queue"][chain]
                        if not isinstance(metrics, Mapping):
                            raise RuntimeError("RUNTIME_LOAD_REJECTIONS_UNMEASURABLE")
                        if (metrics["not_admitted_load"], metrics["accepted"], metrics["queued"]) != (
                            source_heads[chain]["not_admitted_load"],
                            source_heads[chain]["sequence"] + source_heads[chain]["expired_count"], 0,
                        ):
                            raise RuntimeError("RUNTIME_QUEUE_COUNT_MISMATCH")
            # replay.json was written before the head check; keep it authoritative.
            replay_report_path = self.paths.root / "reports/replay.json"
            replay_report = _optional_json(replay_report_path)
            if replay_status != "MATCH":
                _atomic_json(replay_report_path, {
                    "schema_version": "m3m3-prospective-calibration-replay/v1",
                    "campaign_id": self.paths.campaign_id, "chains": {},
                    "status": replay_status, "reason": certification.RESERVE_UNAVAILABLE,
                })
            elif replay_report is not None:
                _atomic_json(replay_report_path, {
                    **replay_report, "chains": replay,
                    "status": "MATCH" if all(value["status"] == "MATCH" for value in replay.values()) else "DIVERGED",
                })
            if any(value["status"] != "MATCH" for value in replay.values()):
                progress_path = self.paths.root / "reports/replay-progress.json"
                progress = _optional_json(progress_path) or {}
                _atomic_json(progress_path, {
                    **progress, "replay_status": "FAILED", "updated_at_utc": utc_now(),
                    "error": {"exception_type": "RuntimeError", "message": "REPLAY_DIVERGED"},
                })
                raise RuntimeError("REPLAY_DIVERGED")
            _finalization_transition(self.paths, "REPLAY_COMPLETE")
            replay_time()
            phase_complete("REPLAY", replay_status=replay_status)

            phase_started("SQLITE_CLEANUP")
            _finalization_transition(self.paths, "SQLITE_CLEANUP_STARTED")
            cleanup = self._final_sqlite_cleanup(final_checkpoint=final)
            if guard_sources:
                self._close_publish_stamps = self._frozen_replay_source_stamps()
            process_blocker = None
            if cleanup["open_writers"] == UNKNOWN or cleanup["orphan_processes"] == UNKNOWN:
                process_blocker = _FINAL_PROCESS_UNKNOWN
            elif cleanup["open_writers"] or cleanup["orphan_processes"]:
                process_blocker = _FINAL_PROCESS_ACTIVE
            if process_blocker:
                cleanup["reason"] = process_blocker
                _atomic_json(self.paths.root / "reports/final-cleanup.json", cleanup)
                _block_campaign_readiness(self.paths, process_blocker)
                raise RuntimeError(process_blocker)
            _finalization_transition(self.paths, "SQLITE_CLEANUP_COMPLETE")
            remaining()
            phase_complete(
                "SQLITE_CLEANUP",
                residual_sidecars=len(cleanup["residual_sidecars"]),
            )

            phase_started("FINAL_REPORT")
            checkpoint_cadence = None
            if self.policy.bounded_live_checkpoints:
                checkpoint_cadence = _checkpoint_cadence(
                    self.paths, self.contract["created_at_utc"],
                    (seal or getattr(self, "_close_anchor", None) or {}).get("cutoff_utc") or final["recorded_at_utc"],
                    self.policy.checkpoint_interval_seconds, remaining,
                )
            report = {
                "schema_version": "m3m3-prospective-calibration-final-report/v1",
                "campaign_id": self.paths.campaign_id,
                **({"checkpoint_cadence": checkpoint_cadence} if checkpoint_cadence is not None else {}),
                "replay_status": replay_status,
                "identity_failures": final["identity_audit"]["failures"],
                "temporal_violations": final["temporal_audit"]["violations"],
                "duplicate_finals": final["identity_audit"]["duplicate_final_snapshots"],
                "pending": final["durable_counts"]["feature_snapshots_pending"],
                **({"evidence_prefix_heads": evidence_heads} if evidence_heads is not None else {}),
                **({"stop_seal_digest": seal["seal_digest"], "cutoff_utc": seal["cutoff_utc"],
                    "capture": drain["capture"]} if seal else {}),
                **({"expired_evaluations": {
                    chain: value["source_expired_count"] for chain, value in replay.items()
                }} if self.policy.signal_validity_seconds is not None else {}),
                **({"runtime_queue": final["durable_counts"]["runtime_queue"]}
                   if self.policy.max_runtime_queued_triggers is not None else {}),
                **({"candidate_register": self._candidate_register_close}
                   if getattr(self, "_candidate_register_close", None) is not None else {}),
                **({"outcome_reference_error": self._outcome_reference_error}
                   if getattr(self, "_outcome_reference_error", None) is not None else {}),
                **({"reference_scheduler": self._reference_scheduler_close}
                   if getattr(self, "_reference_scheduler_close", None) is not None else {}),
                **({"discard_sample": self._discard_sample_close}
                   if getattr(self, "_discard_sample_close", None) is not None else {}),
                "cleanup_residual_sidecars": cleanup["residual_sidecars"],
                "rolling_replay": {
                    chain: {key: record.get(key) for key in ("verified_sequence", "segments", "timeouts", "restart_reason")}
                    for chain, record in self._rolling_state().get("chains", {}).items()
                },
                "written_at_utc": utc_now(),
            }
            if self.policy.capture_market_originals:
                if self._originals_blocked():
                    report["originals_blockers"] = [ORIGINALS_REJECTED]
                if self.policy.market_originals_version == originals.VERSION:
                    report["omitted_originals"] = getattr(self, "_omitted_originals_at_close", UNKNOWN)
                report["channel_bytes"] = counters.summary(
                    self.paths.root, self.contract["created_at_utc"],
                    (seal or getattr(self, "_close_anchor", None) or {}).get("cutoff_utc") or final["recorded_at_utc"],
                )
            if self.policy.close_certification:
                report.update(identity_status=final["identity_audit"].get("status"),
                              temporal_checked=final["temporal_audit"].get("checked"),
                              temporal_status=final["temporal_audit"].get("status"),
                              drain={k: drain.get(k) for k in (
                                  "boundary_utc", "admission_closed", "blocking_total_complete",
                                  "blocking_total", "admitted_delta", "provider_activity",
                              )},
                              reference_coverage_digest=getattr(self, "_coverage_digest", None))
            _atomic_json(self.paths.root / "reports/final-report.json", report)
            register = getattr(self, "_candidate_register_close", None)
            if register is not None and register["status"] == "INCOMPLETE" and self._close_wait(15.0) == 15.0:
                try:
                    _block_campaign_readiness(self.paths, REGISTER_INCOMPLETE)
                except Exception:
                    # Consumers also derive the blocker directly from the final report.
                    pass
            _finalization_transition(self.paths, "FINAL_REPORT_WRITTEN")
            if self.policy.close_certification:
                # Charge the evidence scan to FINAL_REPORT. Only the budget
                # itself is still changing and will be added after publication.
                try:
                    files = certification.manifest.capture(self.paths.root, check_budget=remaining, defer_budget=True)
                except (OSError, ValueError):
                    files = {}
            remaining()
            phase_complete("FINAL_REPORT")
            budget_report["status"] = "COMPLETE"
            budget_report["current_phase"] = None
            budget_report["completed_at_utc"] = utc_now()
            budget_report["margin_seconds"] = round(budget - elapsed(), 6)
            publish_budget()
            remaining()
            if self.policy.close_certification:
                # Bind the finished ledger. The first report has no receipt and cannot grant readiness.
                if files:
                    files = certification.manifest.finish(self.paths.root, files)
                _atomic_json(self.paths.root / certification.manifest.MANIFEST, files)
                report["certification"] = certification.evaluate(
                    self.paths.root, self.contract, report, self.chains, files=files,
                )
                _atomic_json(self.paths.root / "reports/final-report.json", report)
                remaining()
            return final
        except BaseException as error:
            if budget_report["phases"] and budget_report["phases"][-1].get("status") == "RUNNING":
                row = budget_report["phases"][-1]
                row.update({
                    "status": "FAILED",
                    "completed_at_utc": utc_now(),
                    "completed_elapsed_seconds": round(elapsed(), 6),
                    "elapsed_seconds": round(elapsed() - float(row["started_elapsed_seconds"]), 6),
                    "remaining_after_seconds": round(budget - elapsed(), 6),
                })
            budget_report["status"] = "FAILED"
            budget_report["error"] = {
                "exception_type": type(error).__name__, "message": str(error),
                "phase": budget_report.get("current_phase"),
            }
            budget_report["completed_at_utc"] = utc_now()
            budget_report["margin_seconds"] = round(budget - elapsed(), 6)
            publish_budget()
            raise

    @property
    def _rolling_path(self) -> Path:
        return self.paths.root / "reports/rolling-replay.json"

    def _rolling_root(self, chain: str) -> Path:
        return self.paths.replay_root / "rolling" / chain

    def _rolling_state(self) -> dict[str, Any]:
        return getattr(self, "_final_rolling", None) or _optional_json(self._rolling_path) or {
            "schema_version": "m3m3-prospective-calibration-rolling-replay/v1",
            "campaign_id": self.paths.campaign_id, "chains": {},
        }

    def _rolling_record(self, state: dict[str, Any], chain: str) -> dict[str, Any]:
        """Return the verified prefix of a chain, setting aside an inconsistent workspace.

        A crash or timeout inside a segment leaves replayed rows beyond the
        recorded prefix.  The workspace is derived verification state, so it
        is renamed (kept for inspection) and verification restarts at zero.
        """
        record = dict(state["chains"].get(chain) or {"verified_sequence": 0, "segments": 0, "head_entry_hash": None})
        root = self._rolling_root(chain)
        ledger = root / "ledger/shadow-decisions.sqlite3"
        replayed, head_hash = 0, None
        if ledger.exists():
            connection = _readonly(ledger)
            try:
                replayed = int(connection.execute("SELECT COUNT(*) FROM shadow_decision_ledger_v1").fetchone()[0])
                row = connection.execute(
                    "SELECT entry_hash FROM shadow_decision_ledger_v1 ORDER BY sequence DESC LIMIT 1"
                ).fetchone()
                head_hash = None if row is None else row[0]
            except sqlite3.DatabaseError:
                _checkpoint_time_left()
                replayed = -1
            finally:
                connection.close()
        reason = None
        if replayed != int(record["verified_sequence"]):
            reason = "WORKSPACE_PREFIX_MISMATCH"
        elif replayed and head_hash != record.get("head_entry_hash"):
            reason = "WORKSPACE_HEAD_MISMATCH"
        if reason is None and self.policy.verified_dispositions_enabled:
            try:
                prefix = read_signal_replay_prefix_v1(root)
            except (ValueError, OSError):
                prefix = None
            if prefix != self._signal_prefix(record):
                reason = "WORKSPACE_SIGNAL_PREFIX_MISMATCH"
        if reason is not None:
            record = self._restart_rolling_record(chain, record, reason)
        return record

    def _restart_rolling_record(self, chain, record, reason):
        root = self._rolling_root(chain)
        if root.exists():
            aside = root.with_name(f"{chain}-set-aside-{utc_now().replace(':', '').replace('.', '')}")
            root.rename(aside)
        return {"verified_sequence": 0, "segments": 0, "head_entry_hash": None,
                **({"admission": record["admission"]} if "admission" in record else {}),
                "timeouts": int(record.get("timeouts", 0)),
                "restarted_at_utc": utc_now(), "restart_reason": reason}

    def _rolling_proof_anchor(self, chain, check_budget):
        code = self._close_code_identity(check_budget)
        if code["head"] != self.contract["code_head"]:
            raise ValueError("CLOSE_CODE_IDENTITY_MISMATCH")
        return {"schema": "m3m3-close-rolling-proof/v1", "campaign_id": self.paths.campaign_id,
                "campaign_path": str(self.paths.root), "contract_digest": self.contract["contract_digest"],
                "code": code, "chain": chain}

    def _checked_replay_proof(self, chain, record, anchor, check_budget):
        envelope = record.get("close_replay_proof")
        proof = open_proof(envelope, anchor)
        if (record.get("last_status") != "MATCH" or proof is None
                or envelope["digest"] != self._rolling_proof_heads.get((chain, "replay"))
                or not isinstance(proof.get("segments"), list) or not proof["segments"]
                or any(not isinstance(segment, dict) or set(segment) != {"position", "digest"}
                       for segment in proof["segments"])
                or proof.get("head") != self._signal_prefix(record)
                or proof.get("sequence") != record.get("verified_sequence")
                or proof.get("entry_hash") != record.get("head_entry_hash")):
            return None
        try:
            return proof if replay_seed_v1(self._rolling_root(chain), check_budget) == proof.get("seed") else None
        except (OSError, ValueError):
            return None

    @staticmethod
    def _signal_prefix(record: Mapping[str, Any]) -> dict[str, Any]:
        return {"verified_position": record.get("verified_position", 0),
                "verified_signal_digest": record.get("verified_signal_digest")}

    def _rolling_snapshot(self, runtime, record, *, limit=None, check_budget=None):
        extra = {}
        if self.policy.verified_dispositions_enabled:
            prefix = self._signal_prefix(record)
            extra = {"after_position": prefix["verified_position"], "prefix_digest": prefix["verified_signal_digest"]}
        return snapshot_shadow_decision_segment_for_replay_v1(
            runtime, after_sequence=int(record["verified_sequence"]), limit=limit, **extra,
            check_budget=_checkpoint_time_left if _live_checkpoint_deadline.get() is not None else check_budget,
        )

    def _verify_admission(self, chain, *, previous=None, final=False, check_budget=None,
                          proof_anchor=None, proof_status=None):
        config = self.admission_profiles.get(chain)
        if config is None:
            return None
        paths = self.bridges[chain].paths
        if proof_anchor is not None:
            envelope = (previous or {}).get("close_proof")
            if not isinstance(envelope, dict) or envelope.get("digest") != self._rolling_proof_heads.get((chain, "admission")):
                previous = None
        admission = verify_admission_v1(
            config, bridge_db=paths.state_db, history_db=paths.history_db, market_db=self.paths.market_db,
            acquired_db=self.paths.feature_root / "source-history.sqlite3", previous=previous,
            runtime_db=self.paths.runtime_root(chain) / "state/runtime.sqlite3" if final else None,
            trigger_export=paths.trigger_jsonl if final else None, check_budget=check_budget,
            incremental=not final, strict_evidence=getattr(self, "strict_evidence", False),
            deadline=_live_checkpoint_deadline.get(),
            proof_anchor=proof_anchor, proof_status=proof_status,
            **({"supply_register": self.paths.root / REGISTER_FILENAME}
               if chain == "solana" and getattr(self.policy, "curve_supply_valuation", False) else {}),
        )
        if "close_proof" in admission:
            self._rolling_proof_heads[chain, "admission"] = admission["close_proof"]["digest"]
        return admission

    def _rolling_replay(self) -> dict[str, Any]:
        """Replay the newly committed ledger segment of every chain (fail closed on divergence)."""
        if self.admission_profiles.keys() - self.runtimes.keys():
            raise RuntimeError("ADMISSION_REPLAY_CHAIN_MISSING")
        state = self._rolling_state()
        timed_out: list[str] = []
        bounded = _live_checkpoint_deadline.get() is not None
        chains = self.chains
        if bounded and getattr(self, "_next_rolling_chain", None) == chains[-1]:
            chains = chains[::-1]
        for chain in chains:
            runtime = self.runtimes.get(chain)
            if runtime is None:
                continue
            _checkpoint_time_left()
            record = self._rolling_record(state, chain)
            anchor = None
            replay_proof = None
            if self.policy.close_reuse_rolling_proofs:
                anchor = self._rolling_proof_anchor(chain, _checkpoint_time_left)
                if self.policy.verified_dispositions_enabled and self._rolling_root(chain).exists():
                    replay_proof = self._checked_replay_proof(chain, record, anchor, _checkpoint_time_left)
                    if replay_proof is None:
                        record = self._restart_rolling_record(chain, record, "UNVERIFIED_CLOSE_REPLAY_SEED")
            with self._profiler().stage(f"rolling_replay.admission.{chain}"):
                admission = self._verify_admission(
                    chain, previous=record.get("admission"),
                    check_budget=_checkpoint_time_left if bounded or anchor is not None else None,
                    **({"proof_anchor": anchor} if anchor is not None else {}),
                )
            if admission is not None:
                record["admission"] = admission
                if bounded:
                    state["chains"][chain] = record
                    _atomic_json(self._rolling_path, state)
            remaining = _checkpoint_time_left()
            limit = ROLLING_REPLAY_SEGMENT_LIMIT if remaining is None else min(
                ROLLING_REPLAY_SEGMENT_LIMIT, max(1, int(remaining * 10)),
            )
            with self._profiler().stage(f"rolling_replay.snapshot.{chain}"):
                snapshot, last = self._rolling_snapshot(runtime, record, limit=limit)
            if admission is not None and snapshot.triggers:
                verify_admission_segment_v1(
                    self.bridges[chain].paths.state_db, snapshot.triggers,
                    check_budget=_checkpoint_time_left if bounded else None,
                    deadline=_live_checkpoint_deadline.get(),
                )
            if not snapshot.triggers:
                state["chains"][chain] = record
                if bounded:
                    self._next_rolling_chain = chains[0] if chain == chains[-1] else chains[-1]
                continue
            remaining = _checkpoint_time_left()
            try:
                with self._profiler().stage(f"rolling_replay.replay.{chain}"):
                    result = replay_shadow_decision_runtime_v1(
                        replay_root=self._rolling_root(chain), snapshot=snapshot, allow_test_root=True,
                        timeout_seconds=ROLLING_REPLAY_TIMEOUT_SECONDS if remaining is None else remaining,
                        no_progress_seconds=self.policy.replay_no_progress_seconds, incremental=True,
                    )
            except TimeoutError:
                # Leave the partial workspace; the next call sets it aside.
                now = utc_now()
                record["last_error"] = {"code": "ROLLING_REPLAY_TIMEOUT", "at_utc": now}
                record["last_status"] = "TIMEOUT"
                record["timeouts"] = int(record.get("timeouts", 0)) + 1
                state["chains"][chain] = record
                state["events"] = [*state.get("events", []), {
                    "at_utc": now, "chain": chain, "code": "ROLLING_REPLAY_TIMEOUT",
                    "verified_sequence": record["verified_sequence"],
                }][-100:]
                timed_out.append(chain)
                if bounded:
                    self._next_rolling_chain = chains[0] if chain == chains[-1] else chains[-1]
                    break
                continue
            proof_mismatch = (
                snapshot.signal_boundary is not None
                and self._signal_prefix(result) != snapshot.signal_boundary.prefix()
            )
            if result["status"] != "MATCH" or result["head_sequence"] != last or proof_mismatch:
                state["chains"][chain] = {**record, "last_status": "DIVERGED", "last_result": result}
                _atomic_json(self._rolling_path, state)
                raise RuntimeError("ROLLING_REPLAY_DIVERGED")
            state["chains"][chain] = {
                "verified_sequence": last, "head_entry_hash": result["head_entry_hash"] or record.get("head_entry_hash"),
                **(self._signal_prefix(result) if snapshot.signal_boundary is not None else {}),
                **({"admission": admission} if admission is not None else {}),
                "segments": int(record.get("segments", 0)) + 1, "last_status": "MATCH",
                "timeouts": int(record.get("timeouts", 0)),
                "restart_reason": record.get("restart_reason"),
                "last_segment": {"start_sequence": result["start_sequence"], "count": result["actual_count"],
                                 **({"not_admitted_load": result["not_admitted_load"]}
                                    if self.policy.max_runtime_queued_triggers is not None else {}),
                                 "elapsed_seconds": result["performance"]["elapsed_seconds"]},
                "updated_at_utc": utc_now(),
            }
            if anchor is not None and snapshot.signal_boundary is not None:
                segments = [] if replay_proof is None else replay_proof["segments"]
                current = state["chains"][chain]
                current["close_replay_proof"] = seal_proof(anchor, {
                    "segments": [*segments, {
                        "position": current["verified_position"],
                        "digest": replay_segment_content_v1(snapshot, _checkpoint_time_left),
                    }],
                    "head": self._signal_prefix(current), "sequence": last,
                    "entry_hash": current["head_entry_hash"],
                    "seed": replay_seed_v1(self._rolling_root(chain), _checkpoint_time_left),
                })
                self._rolling_proof_heads[chain, "replay"] = current["close_replay_proof"]["digest"]
            if bounded:
                self._next_rolling_chain = chains[0] if chain == chains[-1] else chains[-1]
                _atomic_json(self._rolling_path, state)
        _atomic_json(self._rolling_path, state)
        if timed_out:
            # Surface it in the lifecycle now; the next checkpoint keeps it
            # while the chain's latest rolling attempt is still a timeout.
            self._last_checkpoint_reasons = sorted(set(self._last_checkpoint_reasons) | {"ROLLING_REPLAY_TIMEOUT"})
            _transition(self.paths, "DEGRADED", reason_codes=self._last_checkpoint_reasons)
        return state

    def _freeze_replay_tails(self, *, check_budget=None) -> tuple[dict[str, ShadowDecisionReplaySnapshotV1], dict[str, dict[str, Any]]]:
        """Freeze each chain's unverified ledger tail and record the source head.

        Earlier segments were replayed at checkpoints, so only the tail needs
        frozen inputs; the quiescence check matches a full snapshot's.
        """
        if self.admission_profiles.keys() - self.runtimes.keys():
            raise RuntimeError("ADMISSION_REPLAY_CHAIN_MISSING")
        rolling = self._rolling_state()
        if self.policy.close_reuse_rolling_proofs:
            check_budget = check_budget or self._require_close_time
            self._close_replay_seeds = {}
        snapshots: dict[str, ShadowDecisionReplaySnapshotV1] = {}
        source_heads: dict[str, dict[str, Any]] = {}
        for chain, runtime in self.runtimes.items():
            if check_budget is not None:
                check_budget()
            stats = runtime.state.compact_stats(now_utc=utc_now())
            if stats["pending"] or stats["failed"] or stats["ledger_pending"]:
                raise RuntimeError("REPLAY_SOURCE_NOT_QUIESCENT")
            if self.policy.close_reuse_rolling_proofs:
                snapshots[chain], source_heads[chain], rolling["chains"][chain] = self._freeze_verified_chain(
                    chain, runtime, rolling["chains"].get(chain, {}), check_budget,
                )
                continue
            record = self._rolling_record(rolling, chain)
            rolling["chains"][chain] = record
            signal_proof = {}
            if self.policy.verified_dispositions_enabled:
                validate_signal_intake_frontier_v1(runtime, runtime.trigger_source.read_consistent_snapshot())
                prefix = self._signal_prefix(record)
                signal_proof = verify_sealed_signal_prefix_v1(
                    runtime, position=prefix["verified_position"],
                    sequence=int(record["verified_sequence"]), digest=prefix["verified_signal_digest"],
                    check_budget=check_budget,
                )
            snapshots[chain], _last = self._rolling_snapshot(runtime, record, check_budget=check_budget)
            total = runtime.ledger.entries_total
            head = runtime.ledger.entries_after(total - 1) if total else ()
            source_heads[chain] = {**signal_proof, "sequence": total, "entry_hash": head[0].entry_hash if head else None}
            admission = self._verify_admission(chain, previous=record.get("admission"), final=True, check_budget=check_budget)
            if admission is not None:
                if not self.policy.verified_dispositions_enabled and admission["trigger_count"] != total:
                    raise RuntimeError("ADMISSION_REPLAY_TERMINAL_COUNT_MISMATCH")
                verify_admission_segment_v1(self.bridges[chain].paths.state_db, snapshots[chain].triggers,
                                            check_budget=check_budget)
                source_heads[chain]["admission"] = admission
        if getattr(self, "_stop_seal", None) or self.policy.close_reuse_rolling_proofs:
            self._final_rolling = rolling
        else:
            _atomic_json(self._rolling_path, rolling)
        return snapshots, source_heads

    def _freeze_verified_chain(self, chain, runtime, record, check_budget):
        anchor = self._rolling_proof_anchor(chain, check_budget)
        if runtime.ledger.verify(check_budget=check_budget).status.value != "VALID":
            raise ValueError(f"CLOSE_LEDGER_INVALID:{chain}")
        proof = None
        signal_head = {}
        if self.policy.verified_dispositions_enabled:
            validate_signal_intake_frontier_v1(runtime, runtime.trigger_source.read_consistent_snapshot())
            proof = self._checked_replay_proof(chain, record, anchor, check_budget)
            snapshot, signal_head = freeze_close_signal_replay_v1(
                runtime, [] if proof is None else proof["segments"], check_budget=check_budget,
            )
            boundary = snapshot.signal_boundary
            if proof is not None and (
                boundary.start_position != proof["head"]["verified_position"]
                or boundary.start_sequence != proof["sequence"]
                or boundary.start_digest != proof["head"]["verified_signal_digest"]
            ):
                if boundary.start_position != 0:
                    snapshot, signal_head = freeze_close_signal_replay_v1(runtime, [], check_budget=check_budget)
                proof = None
        else:
            snapshot = snapshot_shadow_decision_runtime_for_replay_v1(runtime, check_budget=check_budget)
        if proof is not None:
            self._close_replay_seeds[chain] = proof["seed"]
        sequence = runtime.ledger.entries_total
        head = runtime.ledger.entries_after(sequence - 1) if sequence else ()
        admission_status = {}
        admission = self._verify_admission(
            chain, previous=record.get("admission"), final=True, check_budget=check_budget,
            proof_anchor=anchor, proof_status=admission_status,
        )
        source = {**signal_head, "sequence": sequence, "entry_hash": head[0].entry_hash if head else None,
                  "proof_reuse": {
                      "recorded_decision_prefix": record.get("verified_sequence", 0),
                      "decision_mode": "CONTENT_VERIFIED_TAIL" if proof is not None else "FULL",
                      "admission": admission_status,
                  }}
        if admission is not None:
            if not self.policy.verified_dispositions_enabled and admission["trigger_count"] != sequence:
                raise RuntimeError("ADMISSION_REPLAY_TERMINAL_COUNT_MISMATCH")
            verify_admission_segment_v1(self.bridges[chain].paths.state_db, snapshot.triggers,
                                        check_budget=check_budget)
            source["admission"] = admission
        return snapshot, source, record if proof is not None else {"verified_sequence": 0, "segments": 0}

    def _replay(
        self, snapshots: Mapping[str, ShadowDecisionReplaySnapshotV1], *, timeout_seconds: float,
        incremental: bool = False,
    ) -> dict[str, Any]:
        started = time.monotonic()
        result: dict[str, Any] = {}
        progress_path = self.paths.root / "reports/replay-progress.json"
        attempts = self.paths.replay_root / "attempts"
        attempt = 1
        while (attempts / f"{attempt:04d}").exists():
            attempt += 1
        attempt_root = attempts / f"{attempt:04d}"
        attempt_root.mkdir(parents=True, exist_ok=False)
        publish_lock = threading.Lock()
        last_published_processed = {chain: 0 for chain in snapshots}
        last_progress_at = {chain: None for chain in snapshots}
        progress_publish_chunk = 500
        replay_started_at = utc_now()
        initial_chains = {
            chain: {
                "replay_started_at": replay_started_at,
                "replay_total_entries": len(getattr(snapshot, "triggers", ())),
                "replay_processed_entries": 0,
                "replay_remaining_entries": len(getattr(snapshot, "triggers", ())),
                "replay_last_sequence": None,
                "replay_last_entry_id": None,
                "replay_last_progress_at": None,
                "replay_rate_entries_per_sec": 0.0,
                "replay_no_progress_seconds": 0.0,
                "replay_status": "NOT_STARTED",
            }
            for chain, snapshot in snapshots.items()
        }
        replay_total = sum(
            int(row["replay_total_entries"]) for row in initial_chains.values()
        )
        _atomic_json(progress_path, {
            "schema_version": "m3m3-prospective-calibration-replay-progress/v1",
            "campaign_id": self.paths.campaign_id,
            "attempt": attempt,
            "chains": initial_chains,
            "replay_started_at": replay_started_at,
            "replay_total_entries": replay_total,
            "replay_processed_entries": 0,
            "replay_remaining_entries": replay_total,
            "replay_last_progress_at": None,
            "replay_status": "RUNNING",
            "updated_at_utc": replay_started_at,
        })

        def publish(chain: str, value: Mapping[str, Any]) -> None:
            with publish_lock:
                processed_value = int(value.get("replay_processed_entries", 0))
                total_value = int(value.get("replay_total_entries", 0))
                if value.get("replay_last_progress_at") is not None:
                    last_progress_at[chain] = value["replay_last_progress_at"]
                terminal = value.get("replay_status") in {
                    "COMPLETE", "FAILED", "TIMED_OUT",
                }
                if (
                    not terminal
                    and processed_value < total_value
                    and processed_value - last_published_processed[chain]
                    < progress_publish_chunk
                ):
                    return
                last_published_processed[chain] = processed_value
                previous = _optional_json(progress_path) or {
                    "schema_version": "m3m3-prospective-calibration-replay-progress/v1",
                    "campaign_id": self.paths.campaign_id, "chains": {},
                }
                chains = dict(previous.get("chains", {}))
                chains[chain] = dict(value)
                total = sum(int(row.get("replay_total_entries", 0)) for row in chains.values())
                processed = sum(int(row.get("replay_processed_entries", 0)) for row in chains.values())
                published_last_progress_at = last_progress_at[chain] or previous.get(
                    "replay_last_progress_at"
                )
                report = {
                    **previous, "chains": chains,
                    "replay_started_at": previous.get("replay_started_at") or value.get("replay_started_at"),
                    "replay_total_entries": total, "replay_processed_entries": processed,
                    "replay_remaining_entries": total - processed,
                    "replay_last_progress_at": published_last_progress_at,
                    "replay_status": value.get("replay_status"), "updated_at_utc": utc_now(),
                }
                _atomic_json(progress_path, report)
                _transition(
                    self.paths, "STOPPING", manager_pid=os.getpid(), reason_codes=[],
                    replay_status=report["replay_status"], replay_processed_entries=processed,
                    replay_total_entries=total, replay_last_progress_at=report["replay_last_progress_at"],
                )

        try:
            def replay_chain(
                chain: str, snapshot: ShadowDecisionReplaySnapshotV1,
            ) -> dict[str, Any]:
                # SQLite resources are opened by replay inside this worker and
                # are closed there; no live connection crosses thread bounds.
                seed = self._rolling_root(chain)
                if incremental and self.policy.close_reuse_rolling_proofs:
                    root = attempt_root / chain
                    expected = self._close_replay_seeds.get(chain)
                    if expected is not None:
                        shutil.copytree(seed, root, symlinks=True)

                        def seed_budget():
                            if time.monotonic() - started >= timeout_seconds:
                                raise TimeoutError("REPLAY_TIMEOUT")

                        if replay_seed_v1(root, seed_budget) != expected:
                            raise ValueError("CLOSE_REPLAY_SEED_CHANGED_AFTER_FREEZE")
                elif incremental and not getattr(self, "_stop_seal", None):
                    root = seed
                else:
                    root = attempt_root / chain
                    if incremental and seed.exists():
                        shutil.copytree(seed, root)
                if root.exists() and not incremental:
                    raise ValueError(f"REPLAY_ROOT_ALREADY_EXISTS:{chain}")
                remaining = timeout_seconds - (time.monotonic() - started)
                if remaining <= 0:
                    raise TimeoutError("REPLAY_TIMEOUT")
                return replay_shadow_decision_runtime_v1(
                    replay_root=root, snapshot=snapshot, allow_test_root=True,
                    timeout_seconds=remaining,
                    no_progress_seconds=min(self.policy.replay_no_progress_seconds, remaining),
                    progress_callback=lambda value: publish(chain, value),
                    incremental=incremental,
                )

            ordered = tuple(snapshots.items())
            with ThreadPoolExecutor(
                max_workers=max(1, min(2, len(ordered))),
                thread_name_prefix="m3m3-replay",
            ) as executor:
                futures = {
                    chain: executor.submit(replay_chain, chain, snapshot)
                    for chain, snapshot in ordered
                }
                # Preserve deterministic report ordering independently of
                # worker completion order.
                for chain, _snapshot in ordered:
                    result[chain] = futures[chain].result()
            _atomic_json(self.paths.root / "reports/replay.json", {
                "schema_version": "m3m3-prospective-calibration-replay/v1",
                "campaign_id": self.paths.campaign_id,
                "chains": result,
                "attempt": attempt,
                "status": "MATCH" if all(row["status"] == "MATCH" for row in result.values()) else "DIVERGED",
            })
            return result
        except BaseException as error:
            _atomic_json(self.paths.root / "reports/replay-timeout.json", {
                "schema_version": "m3m3-prospective-calibration-replay-timeout/v1",
                "campaign_id": self.paths.campaign_id, "recorded_at_utc": utc_now(),
                "exception_type": type(error).__name__, "message": str(error),
                "progress": _optional_json(progress_path),
                "sqlite": _replay_sqlite_summary(self.paths.replay_root),
            })
            raise

    def _stop_capture_workers(self, *, clean: bool, progress: dict | None = None) -> None:
        if getattr(self, "_capture_workers_stopped", False):
            return
        for chain, worker in getattr(self, "capture_workers", {}).items():
            if (_capture_worker_abandoned_or_failed(worker)
                    and _capture_worker_alive(worker)):
                # A live abandoned/failed thread owns its SQLite handles. Do
                # not send another close command or inspect its files here.
                if clean:
                    raise RuntimeError(f"CAPTURE_WORKER_NOT_QUIESCENT:{chain}")
                continue
            timeout = self._close_wait(CAPTURE_WORKER_STOP_TIMEOUT_SECONDS)
            if timeout <= 0:
                if clean:
                    raise TimeoutError("STOPPING_TIMEOUT")
                worker.abandon()
            else:
                started = time.monotonic()
                try:
                    worker.stop(clean=clean, timeout_seconds=timeout)
                finally:
                    if progress is not None:
                        progress[chain] = {"allocated_seconds": round(timeout, 6),
                                           "elapsed_seconds": round(time.monotonic() - started, 6),
                                           "thread_alive": _capture_worker_alive(worker)}
        self._capture_workers_stopped = True

    def _close_pipeline(self, *, clean: bool) -> None:
        if getattr(self, "_pipeline_closed", False):
            return
        if rotation := getattr(self, "_live_integrity", None):
            rotation.stop()
        if clean and not getattr(self, "_stop_seal", None):
            # The files must equal the final SQLite state (offline replay
            # reads risk-contexts.json).
            for bridge in self.bridges.values():
                bridge.publish_exports()
        self._stop_capture_workers(clean=clean)
        for runtime in self.runtimes.values():
            runtime.close(clean=clean)
        for reader in self.history_readers.values():
            reader.close()
        if not getattr(self, "_closing_from_seal", False):
            for bridge in self.bridges.values():
                bridge.close(clean=clean)
        if self.source_store is not None:
            self.source_store.close()
        if self.evidence_store is not None:
            self.evidence_store.close()
        if getattr(self, "developer_memory", None) is not None:
            self.developer_memory.close()
            self.developer_memory = None
        sampling = getattr(getattr(self, "policy", None), "discard_sample_requests_per_hour", None) is not None
        if not sampling:
            self._close_reference_outcomes(clean=clean)
        if clean:
            self._drain_mint_supplies()
            self._sync_candidate_admission(at_close=True)
        if sampling:
            self._close_reference_outcomes(clean=clean)
        self._pipeline_closed = True

    def _record_reference_failure(self) -> None:
        # A separate operational marker lets readers see failure even while
        # the manager is in a long cycle. Only the manager writes lifecycle.
        marker = self.paths.root / REFERENCE_FAILURE_MARKER
        try:
            marker.parent.mkdir(parents=True, exist_ok=True)
            marker.touch()
        except OSError:
            print(REFERENCE_WORKER_FAILED, file=sys.stderr, flush=True)

    def _originals_blocked(self) -> bool:
        return bool(getattr(getattr(self, "policy", None), "capture_market_originals", False) and (
            getattr(getattr(self, "reference_outcomes", None), "originals_blocked", False)
            or getattr(self, "_originals_blocked_at_close", False)
            or (self.paths.root / ORIGINALS_REJECTION_MARKER).exists()
        ))

    def _reference_failed(self) -> bool:
        reference = getattr(self, "reference_outcomes", None)
        return bool(getattr(self, "_reference_start_error", None) or getattr(reference, "error", None)
                    or (reference is not None and not reference.stop_requested.is_set()
                        and not reference.worker.is_alive()))

    def _reference_collector(self) -> OutcomeReferenceV1:
        reference_v2 = self.policy.reference_scheduler == "v2"
        collector = OutcomeReferenceV2 if reference_v2 else OutcomeReferenceV1
        budget = self.policy.reference_requests_per_hour if reference_v2 else self.policy.reference_requests_per_minute
        return collector(
            self.paths.root / "outcome-reference.sqlite3", self.paths.market_db,
            self.paths.intake_root("solana") / "bridge-state.sqlite3",
            self.paths.runtime_root("solana") / "ledger/shadow-decisions.sqlite3",
            budget,
            shared_budget=GeckoSharedBudgetV1(self._gecko_budget_path()),
            on_failure=self._record_reference_failure,
            **({"campaign_start": self.contract["created_at_utc"],
                "strict_sample_priority": self.policy.discard_sample_expanded,
                "capture_market_originals": self.policy.capture_market_originals,
                "originals_version": self.policy.market_originals_version,
                "liquidity_loss_verification": self.policy.liquidity_loss_verification,
                "prioritize_reference_liquidity": self.policy.prioritize_reference_liquidity} if reference_v2 else {}),
            **({"sample_register": self.paths.root / REGISTER_FILENAME,
                "sample_requests_per_hour": self.policy.discard_sample_requests_per_hour}
               if self.policy.discard_sample_requests_per_hour is not None else {}),
        )

    def _close_reference_outcomes(self, *, clean: bool) -> None:
        policy = getattr(self, "policy", None)
        sampling = getattr(policy, "discard_sample_requests_per_hour", None) is not None
        reference_v2 = getattr(policy, "reference_scheduler", "v1") == "v2"
        reference = getattr(self, "reference_outcomes", None)
        startup_error = getattr(self, "_reference_start_error", None)
        if (reference is None and startup_error is None and
                not (clean and (reference_v2 or getattr(policy, "reference_requests_per_minute", None)))):
            return
        report = {"worker_error": startup_error}
        cutoff = None
        try:
            if startup_error is None:
                # Close recovery can finish a reference store without polling the provider.
                reference = reference or self._reference_collector()
                seal = getattr(self, "_stop_seal", None) or {}
                if (sampling or reference_v2) and not seal:
                    seal = getattr(self, "_close_anchor", None) or {}
                timeout = self._close_wait(40.0) / 4
                cutoff = seal.get("cutoff_utc") or getattr(reference, "close_cutoff", None) or utc_now()
                reference.stop(cutoff, timeout, finalize=clean)
                report.update(reference.report())
                if (report["worker_running"] or timeout == 0) and report["worker_error"] is None:
                    report["worker_error"] = "REFERENCE_CLOSE_TIMEOUT"
        except Exception as exc:
            report["worker_error"] = f"{type(exc).__name__}:{exc}"
        if clean and sampling:
            if getattr(policy, "close_certification", False):
                try:
                    proof = self._audit_discard_sample(reference, report)
                    if not isinstance(proof, dict):
                        raise ValueError("DISCARD_SAMPLE_MISSING")
                except Exception as exc:
                    proof = {"status": "INCOMPLETE", "reason": f"{type(exc).__name__}:{exc}"}
                # Preserve the producer's evidence verbatim on success. A missing
                # cutoff on a COMPLETE proof must fail the linked receipt.
                self._discard_sample_close = (proof if proof.get("status") == "COMPLETE"
                                              else {"cutoff_utc": cutoff, **proof})
            else:
                self._discard_sample_close = self._audit_discard_sample(reference, report)
            report["discard_sample"] = self._discard_sample_close
        if clean and reference_v2:
            self._reference_scheduler_close = report.get("scheduler_evidence") or {
                "status": "INCOMPLETE", "scheduler": "v2", "reason": report["worker_error"],
            }
        # A report error must not discard the worker's in-memory fallback.
        self._originals_blocked_at_close = bool(getattr(reference, "originals_blocked", False)
                                                or ORIGINALS_REJECTED in report.get("originals_blockers", ()))
        self._omitted_originals_at_close = report.get("omitted_originals", UNKNOWN)
        self._outcome_reference_error = report["worker_error"]
        self.reference_outcomes = reference if (sampling or reference_v2) and report.get("worker_running") else None
        try:
            _atomic_json(self.paths.root / "reports/outcome-reference.json", report)
        except Exception as exc:
            if self._outcome_reference_error is None:
                self._outcome_reference_error = f"REFERENCE_REPORT_WRITE_FAILED:{type(exc).__name__}"
        if clean:
            self._write_reference_coverage(report, cutoff)

    def _write_reference_coverage(self, reference_report, cutoff):
        if cutoff is None or reference_report["worker_error"] or reference_report.get("report_error"):
            coverage = {"status": "INCOMPLETE", "reason": "REFERENCE_WORKER_INCOMPLETE"}
        else:
            try:
                deadline = time.monotonic() + self._close_wait(certification.COVERAGE_SECONDS)
                coverage = read_coverage_metrics(
                    self.paths.root, cutoff,
                    {chain: self.paths.intake_root(chain) / "bridge-state.sqlite3"
                     for chain in self.admission_profiles},
                    chains=self.chains,
                    sampling=self.policy.discard_sample_requests_per_hour is not None,
                    expired=lambda: time.monotonic() >= deadline,
                )
                if getattr(self.policy, "close_certification", False) and time.monotonic() >= deadline:
                    raise TimeoutError("reference coverage audit budget exhausted")
            except Exception as exc:
                coverage = {"status": "INCOMPLETE", "reason": type(exc).__name__}
        self._coverage_digest = None
        try:
            _atomic_json(self.paths.root / "reports/reference-coverage.json", coverage)
            if getattr(self.policy, "close_certification", False):
                self._coverage_digest = canonical_digest(coverage)
        except OSError as exc:
            print(f"REFERENCE_COVERAGE_REPORT_WRITE_FAILED:{type(exc).__name__}", file=sys.stderr)

    def _audit_discard_sample(self, reference, report):
        incomplete = {"status": "INCOMPLETE", "cohort": discard_sample.COHORT}
        if report["worker_error"] or report.get("report_error"):
            return dict(incomplete, reason="REFERENCE_WORKER_INCOMPLETE")
        if (getattr(self, "_candidate_register_close", None) or {}).get("status") != "COMPLETE":
            return dict(incomplete, reason=REGISTER_INCOMPLETE)
        certified = getattr(self.policy, "close_certification", False)
        started = time.monotonic()
        if certified:
            # The stop seal already exists. Protect cleanup/report, coverage and
            # the full configured replay tail. Spend at most 1/8 of the surplus.
            reserve = self._cleanup_reserve + self.policy.replay_timeout_seconds + certification.COVERAGE_SECONDS
            remaining = max(0.0, self._close_deadline - started)
            allocation = max(0.0, remaining - reserve) / certification.SAMPLE_DIVISOR
            self._sample_budget.update(remaining_seconds=remaining, protected_seconds=reserve,
                                       allocated_seconds=allocation)
        else:
            deadline = started + self._close_wait(20.0) / 2

        def expired():
            if certified:
                return time.monotonic() - started >= allocation
            return time.monotonic() >= deadline

        try:
            if certified and expired():
                raise TimeoutError("discard sample audit budget exhausted")
            with ExitStack() as stack:
                def read(path):
                    handle = stack.enter_context(closing(readonly(path)))
                    handle.set_progress_handler(expired, 1000)
                    return handle

                journal, outcomes = read(reference.sample_register), read(reference.path)
                bridge = read(reference.bridge) if reference.bridge.is_file() else None
                ledger = read(reference.ledger) if reference.ledger.is_file() else None
                version = discard_sample.journal_version(journal, expected=discard_sample.contract_version(self.contract))
                seed = discard_sample.campaign_seed(self.paths.campaign_id, version)
                if certified and (bridge is None or ledger is None
                                  or not discard_sample.table_exists(bridge, "decision_intake_trigger_v1")
                                  or not discard_sample.table_exists(ledger, "shadow_decision_ledger_v1")):
                    raise ValueError("DISCARD_SAMPLE_EXCLUSION_SOURCE_MISSING")
                proof = sample_evidence(journal, outcomes, seed, reference.close_cutoff, bridge=bridge,
                                        ledger=ledger, expired=expired, scheduler=self.policy.reference_scheduler,
                                        reject_bool=getattr(self.policy, "capture_market_originals", False))
        except Exception as exc:
            proof = dict(incomplete, reason=f"{type(exc).__name__}:{exc}")
        if certified:
            # The receipt and the decision must describe the same instant.
            elapsed = time.monotonic() - started
            self._sample_budget["elapsed_seconds"] = elapsed
            if not 0 <= elapsed < allocation:
                return dict(incomplete, reason="TimeoutError:discard sample audit budget exhausted")
        return proof

    def _validate_close_retry(self, last_attempt) -> tuple[dict[str, Any] | None, dict[str, Any], dict[str, Any]]:
        paths = self.paths
        for path in (paths.contract, paths.lifecycle, paths.manager_pid, paths.finalization):
            self._require_close_path(path)
        if paths.classification.exists():
            self._require_close_path(paths.classification)
            classification = _read_json(paths.classification).get("classification")
            if not isinstance(classification, str) or not classification.strip():
                raise ValueError("CLOSE_CAMPAIGN_CLASSIFICATION_UNVERIFIABLE")
            if classification.upper() in NON_RESUMABLE_CLASSIFICATIONS:
                raise ValueError("CLOSE_CAMPAIGN_FORENSIC_CLASSIFICATION")
        lifecycle = _read_json(paths.lifecycle)
        manager = _read_json(paths.manager_pid)
        finalization = _read_json(paths.finalization)
        for record in (lifecycle, manager, finalization, self.contract):
            if record["campaign_id"] != paths.campaign_id:
                raise ValueError("CLOSE_CAMPAIGN_IDENTITY_MISMATCH")
        if manager["pid"] != lifecycle["manager_pid"]:
            if (last_attempt is None or (last_attempt[1]["manager"] != manager
                    and _read_json(last_attempt[0] / paths.manager_pid.name) != manager)
                    or _read_json(last_attempt[0] / paths.lifecycle.name) != lifecycle):
                raise ValueError("CLOSE_MANAGER_IDENTITY_MISMATCH")
        require_stopped_process(manager["pid"], manager["process_create_time"], is_running=_same_process_running)
        seal = None
        if paths.stop_seal.exists() or paths.stop_seal.is_symlink():
            self._require_close_path(paths.stop_seal)
            seal = _read_json(paths.stop_seal)
            if seal.get("schema_version") == CLOSE_INTENT_PROTOCOL:
                raise ValueError("CLOSE_STOP_SEAL_V1_NO_COMPLETION_PROOF")
        failure_path = paths.root / "reports/finalization-failure.json"
        previous_error = finalization["finalization_error"] or {}
        if finalization["finalization_status"] == "FAILED" and failure_path.exists():
            self._require_close_path(failure_path)
            published_failure = _read_json(failure_path)
            if previous_error and previous_error != published_failure:
                raise ValueError("CLOSE_FAILURE_REPORT_CONTRADICTORY")
            previous_error = published_failure
        if previous_error and previous_error.get("close_retry_eligible") is not True:
            if previous_error.get("message") == "CLOSE_RETRY_ATTEMPTS_EXHAUSTED":
                raise ValueError("CLOSE_RETRY_ATTEMPTS_EXHAUSTED")
            raise ValueError("CLOSE_ATTEMPT_FAILED_UNSAFELY")
        retryable_timeout = (
            lifecycle["state"] == "FAILED" and finalization["finalization_status"] == "FAILED"
            and previous_error.get("close_retry_eligible") is True
            and previous_error.get("message") == lifecycle["error"]
        )
        phase = finalization["finalization_phase"]
        if ((lifecycle["state"] != "STOPPING" and not retryable_timeout and not (
                phase == "STOP_REQUESTED" and lifecycle["state"] in {"STARTING", "RUNNING", "DEGRADED"}
            ))
                or finalization.get("close_protocol") != CLOSE_INTENT_PROTOCOL
                or self.contract["roots"]["campaign"] != str(paths.root)
                or not finalization["admission_closed"]
                or finalization["finalization_status"] not in {"RUNNING", "FAILED", "COMPLETE"}
                or (finalization["finalization_status"] == "FAILED" and not previous_error)
                or (finalization["finalization_status"] == "COMPLETE") !=
                    (finalization["finalization_phase"] == "CLOSED")
                or phase not in FINALIZATION_PHASES - {"NOT_STARTED"}):
            raise ValueError("CLOSE_ATTEMPT_NOT_RETRYABLE")
        anchor = finalization.get("stop_anchor")
        if (not isinstance(anchor, dict) or anchor["contract_digest"] != self.contract["contract_digest"]
                or (anchor["cutoff_utc"] is not None and (
                    canonical_utc(anchor["cutoff_utc"]) != anchor["cutoff_utc"]
                    or anchor["cutoff_utc"] < self.contract["created_at_utc"]
                ))):
            raise ValueError("CLOSE_STOP_ANCHOR_MISMATCH")
        self._close_anchor = anchor
        if seal is None and (finalization.get("stop_seal_digest") is not None
                or phase not in {"STOP_REQUESTED", "DRAIN_STARTED", "DRAIN_COMPLETE", "OUTCOME_RECONCILE_STARTED"}):
            raise ValueError("CLOSE_STOP_SEAL_MISSING")
        if seal is None and _git_head() != self.contract["code_head"]:
            raise ValueError("CLOSE_CODE_IDENTITY_MISMATCH")
        return seal, finalization, lifecycle

    def _verify_close_sqlite(self, check_budget) -> None:
        def sqlite_progress() -> int:
            check_budget()
            return 0

        for path in _checkpoint_stores(self.paths, strict_evidence=getattr(self, "strict_evidence", False)):
            self._require_close_path(path)
            check_budget()
            require_sqlite_header(path)
            with closing(_readonly(path, timeout=min(30.0, check_budget()))) as db:
                db.set_progress_handler(sqlite_progress, 10000)
                try:
                    result = [row[0] for row in db.execute("PRAGMA quick_check")]
                except sqlite3.Error:
                    check_budget()
                    raise
                if result != ["ok"]:
                    raise ValueError(f"CLOSE_SQLITE_INVALID:{path.name}")

    def _validate_stop_seal(self, seal, finalization, lifecycle, check_budget) -> None:
        paths = self.paths
        digest = seal["seal_digest"]
        phase_link = finalization.get("stop_seal_digest")
        cutoff = canonical_utc(seal["cutoff_utc"])
        if (seal["schema_version"] != CLOSE_SEAL_SCHEMA or seal["campaign_id"] != paths.campaign_id
                or seal["campaign_path"] != str(paths.root)
                or seal["contract_digest"] != self.contract["contract_digest"]
                or cutoff != seal["cutoff_utc"] or cutoff != self._close_anchor["cutoff_utc"]
                or seal["supervisor"] != self._close_anchor["supervisor"]
                or digest != canonical_digest({key: value for key, value in seal.items() if key != "seal_digest"})
                or (phase_link != digest and
                    (phase_link is not None or finalization["finalization_phase"] != "OUTCOME_RECONCILE_STARTED"))):
            raise ValueError("CLOSE_STOP_SEAL_MISMATCH")
        _require_zero_drain_proof(seal["drain_proof"], self.chains)
        self._verified_market_stop(seal["supervisor"])
        if seal["code"] != self._close_code_identity(check_budget) or seal["code"]["head"] != self.contract["code_head"]:
            raise ValueError("CLOSE_CODE_IDENTITY_MISMATCH")
        if seal["input_digests"] != self._close_input_digests(check_budget):
            raise ValueError("CLOSE_SEALED_INPUT_CHANGED")
        if getattr(self, "strict_evidence", False):
            previous = _read_json(paths.root / "reports/evidence-prefix.json")
            heads = seal.get("evidence_prefix_heads") or {}
            proof = campaign_evidence_proof_v1(
                paths, self.chains, previous=previous, close=True, check_budget=check_budget,
            )
            proof["graph_heads"] = verify_graph_heads_v1(
                paths, self.chains, proof["streams"], sealed_heads=heads.get("graph", {}), check_budget=check_budget,
            )
            if sealed_evidence_heads_v1(proof) != heads:
                raise ValueError("CLOSE_SEALED_EVIDENCE_PREFIX_CHANGED")
        self._verify_close_frontiers(seal["frontiers"], cutoff, check_budget)
        archives, latest = self._close_checkpoints(check_budget)
        if (archives != seal["checkpoints"] or latest != seal["checkpoint_id"]
                or lifecycle["last_checkpoint_id"] != latest):
            raise ValueError("CLOSE_CHECKPOINT_CONTRADICTORY")

    def _close_attempt_history(self, history: Path) -> list[tuple[Path, dict[str, Any]]]:
        records = []
        if not history.exists():
            return records
        if not history.is_dir() or history.resolve() != history:
            raise ValueError("CLOSE_ATTEMPT_HISTORY_UNVERIFIABLE")
        for archive in sorted(path for path in history.iterdir() if not path.name.startswith(".original-")):
            self._require_close_time()
            path = archive / "retry.json"
            self._require_close_path(path)
            row = _read_json(path)
            if (archive.name != f"{len(records) + 1:04d}" or row["campaign_id"] != self.paths.campaign_id
                    or type(row["charged"]) is not bool):
                raise ValueError("CLOSE_ATTEMPT_HISTORY_UNVERIFIABLE")
            records.append((archive, row))
        # The archive rename is the last step before validation. A staged
        # receipt therefore belongs to an exited, uncharged invocation.
        for staged in sorted(history.glob(".original-*")):
            self._require_close_time()
            if staged.resolve() != staged or not staged.is_dir():
                raise ValueError("CLOSE_ATTEMPT_HISTORY_UNVERIFIABLE")
            path = staged / "retry.json"
            if path.exists() or path.is_symlink():
                self._require_close_path(path)
                row = _read_json(path)
                if (row["campaign_id"] != self.paths.campaign_id or row["status"] not in {"STARTING", "INTERRUPTED"}
                        or row["charged"] is not False):
                    raise ValueError("CLOSE_ATTEMPT_HISTORY_UNVERIFIABLE")
                identity = row["manager"]
                if identity is None:
                    if (row["status"], row["reason"]) != ("INTERRUPTED", "CLOSE_STAGED_RECEIPT_MISSING"):
                        raise ValueError("CLOSE_ATTEMPT_HISTORY_UNVERIFIABLE")
                else:
                    require_stopped_process(
                        identity["pid"], identity["process_create_time"], is_running=_same_process_running,
                    )
                    row = {**row, "status": "INTERRUPTED",
                           "reason": "CLOSE_MANAGER_EXITED_BEFORE_ARCHIVE"}
            else:
                # The writer guard is held. An older invocation can have left
                # partial copies with neither a receipt nor a manager identity.
                row = {"campaign_id": self.paths.campaign_id, "manager": None,
                       "charged": False, "status": "INTERRUPTED", "reason": "CLOSE_STAGED_RECEIPT_MISSING"}
            _atomic_json(path, row)
            archive = history / f"{len(records) + 1:04d}"
            staged.rename(archive)
            records.append((archive, row))
        return records

    def _archive_close_attempt(self, history, number, attempt, check_budget) -> Path:
        paths = self.paths
        history.mkdir(parents=True, exist_ok=True)
        staged = Path(tempfile.mkdtemp(prefix=".original-", dir=history))
        archive = history / f"{number:04d}"
        try:
            _atomic_json(staged / "retry.json", attempt)
            for path in (paths.lifecycle, paths.manager_pid, paths.finalization, *(
                paths.root / "reports" / filename for filename in (
                    "drain-progress.jsonl", "final-drain-timeout.json", "finalization-budget.json",
                    "finalization-failure.json", "replay.json", "replay-progress.json", "replay-timeout.json",
                    "final-cleanup.json", "final-report.json",
                    *(("outcome-reference.json", "reference-coverage.json") if self.policy.close_certification else ()),
                )
            )):
                if path.exists():
                    shutil.copyfile(path, staged / path.name)
                check_budget()
            staged.rename(archive)
        finally:
            if staged.is_dir():
                shutil.rmtree(staged)
        return archive / "retry.json"

    def _open_close_retry(self, seal, check_budget) -> None:
        self._recovering_close = True
        self._closing_from_seal = seal is not None
        self._stop_seal = seal
        if seal:
            checkpoint = _load_checkpoint_reference(self.paths, seal["checkpoint_id"])
            self._last_pipeline_boundary = max(map(
                parse_utc, (seal["cutoff_utc"], checkpoint["recorded_at_utc"]),
            ))
            for chain in self.chains:
                self.bridges[chain] = _SealedIntakeV1(DurableDecisionIntakeBridgePathsV1.create(
                    self.paths.intake_root(chain), allow_test_root=True,
                ))
        else:
            self._recover_market_stop(self._close_anchor["supervisor"], check_budget)
            self._verify_close_sqlite(check_budget)
            self.evidence_store = FeatureEvidenceStoreV1(self.paths.feature_root / "feature-evidence.sqlite3")
            self._open_admitted_watch(frozen=True)
            self._open_intake_bridges(recovering_close=True)
            self._restore_pipeline_boundary()
        for chain in self.chains:
            self._open_capture_worker(chain, periodic=False, timeout_seconds=min(
                CAPTURE_WORKER_START_TIMEOUT_SECONDS, check_budget(),
            ))

    def _activate_close_manager(self, manager) -> None:
        _atomic_json(self.paths.manager_pid, manager)
        _transition(self.paths, "STOPPING", manager_pid=os.getpid(), reason_codes=[])

    def _close_writers_alive(self) -> bool:
        return (any(thread.is_alive() for thread in getattr(self, "_drain_threads", {}).values())
                or any(_capture_worker_alive(worker) for worker in self.capture_workers.values()))

    def _release_quiesced_writer_guard(self, guard) -> None:
        if self._close_writers_alive():
            # The process still owns writer threads. Recovery can reclaim
            # the guard only after this process has exited.
            self._retained_writer_guard = guard
        else:
            guard.release()

    def resume_close(self) -> int:
        """Recover a close under the writer guard, starting a new bounded budget."""
        paths = self.paths
        guard = ProspectiveCampaignWriterGuardV1(paths.writer_lock, legacy_identity_path=paths.manager_pid)
        guard.acquire()
        result = 1
        owns_manager = False
        attempt_path = None
        preflight_complete = False
        history = paths.root / "reports/close-attempts"
        check_budget = self._require_close_time

        try:
            self._start_close_budget(new_attempt=True)
            _, started_at = self._close_started
            records = self._close_attempt_history(history)
            last_attempt = next((record for record in reversed(records) if record[1]["reason"] not in {
                "CLOSE_MANAGER_EXITED_BEFORE_ARCHIVE", "CLOSE_STAGED_RECEIPT_MISSING",
            }), None)
            if last_attempt is not None:
                archive, previous = last_attempt
                identity = previous["manager"]
                require_stopped_process(identity["pid"], identity["process_create_time"], is_running=_same_process_running)
            if last_attempt is not None and previous["status"] in {"STARTING", "RUNNING"}:
                _atomic_json(archive / "retry.json", {
                    **previous, "status": "INTERRUPTED", "reason": "CLOSE_MANAGER_EXITED",
                })
            seal, finalization, lifecycle = self._validate_close_retry(last_attempt)
            used = sum(row["charged"] for _, row in records)
            manager = {
                "schema_version": SCHEMA_VERSION, "campaign_id": paths.campaign_id,
                "pid": os.getpid(), "started_at_utc": started_at,
                "process_create_time": psutil.Process().create_time(), "operation": "resume-close",
            }
            attempt = {
                "campaign_id": paths.campaign_id, "manager": manager, "charged": False,
                "stop_seal_digest": seal["seal_digest"] if seal else None,
                "retry_started_at_utc": started_at, "budget_seconds": self.policy.finalization_timeout_seconds,
                "status": "STARTING", "reason": "RECOVER_SEALED_CLOSE" if seal else "RECOVER_STOP_DRAIN",
            }
            attempt_path = self._archive_close_attempt(history, len(records) + 1, attempt, check_budget)
            if seal is not None:
                self._validate_stop_seal(seal, finalization, lifecycle, check_budget)
                self._verify_close_sqlite(check_budget)
                self._close_ledger_anchors(check_budget, sealed=seal["ledger_anchors"])
            if used >= MAX_CLOSE_RETRIES:
                self._record_finalization_failure(
                    RuntimeError("CLOSE_RETRY_ATTEMPTS_EXHAUSTED"),
                    manager_pid=_read_json(paths.manager_pid)["pid"],
                )
                raise ValueError("CLOSE_RETRY_ATTEMPTS_EXHAUSTED")
            preflight_complete = True
            self._open_close_retry(seal, check_budget)
            check_budget()
            # This publication charges the attempt before any drain or replay work.
            # Startup may open/repair existing stores, but never runs a cycle.
            charged = {**attempt, "status": "RUNNING", "charged": True}
            _atomic_json(attempt_path, charged)
            attempt = charged
            self._activate_close_manager(manager)
            owns_manager = True
            _finalization_transition(paths, "DRAIN_STARTED", close_attempt=used + 2, **(
                {"stop_seal_digest": seal["seal_digest"]} if seal else {}
            ))
            close_reasons = finalization.get("close_reason_codes", [])
            final = self._run_finalization(close_reasons)
            # A successful certified retry must seal the final attempt record.
            # Only this known RUNNING -> COMPLETE write may update the map.
            sealed_attempt = False
            if self.policy.close_certification:
                report_path = paths.root / "reports/final-report.json"
                report = _read_json(report_path)
                if report["certification"]["verdict"] == "PASS":
                    files = certification.manifest.load(paths.root)
                    if (certification.evaluate(paths.root, self.contract, report, self.chains, files=files)
                            != report["certification"] or _read_json(attempt_path) != attempt):
                        raise ValueError("CLOSE_CERTIFICATION_CHANGED")
                    _atomic_json(attempt_path, {**attempt, "status": "COMPLETE", "reason": "CLOSED_MATCH"})
                    files = certification.manifest.finish(paths.root, files, path=attempt_path)
                    _atomic_json(paths.root / certification.manifest.MANIFEST, files)
                    report["certification"] = certification.evaluate(
                        paths.root, self.contract, report, self.chains, files=files,
                    )
                    _atomic_json(report_path, report)
                    sealed_attempt = True
            self._publish_close(final, close_reasons)
            result = 2 if getattr(self, "_certification_failed", False) else 0
            if not sealed_attempt:
                _atomic_json(attempt_path, {**attempt, "status": "COMPLETE",
                                            "reason": certification.FAILED if result else "CLOSED_MATCH"})
        except BaseException as exc:
            if attempt_path is not None and result == 1:
                transient_startup = not attempt["charged"] and _close_startup_transient(exc)
                _atomic_json(attempt_path, {
                    **attempt, "status": ("PREFLIGHT_FAILED" if not preflight_complete
                                          else "FAILED" if attempt["charged"] else "STARTUP_FAILED"),
                    "reason": f"{type(exc).__name__}:{exc}",
                })
                if preflight_complete and transient_startup:
                    for worker in self.capture_workers.values():
                        worker.abandon()
                    self._close_pipeline(clean=False)
                elif preflight_complete:
                    if not owns_manager:
                        self._activate_close_manager(manager)
                        owns_manager = True
                    if attempt["charged"] and used + 1 >= MAX_CLOSE_RETRIES and _retryable_close_error(exc):
                        exc = RuntimeError("CLOSE_RETRY_ATTEMPTS_EXHAUSTED")
                    self._record_finalization_failure(exc)
            if not isinstance(exc, Exception):
                raise
            print(f"ERROR:{type(exc).__name__}:{exc}", file=sys.stderr)
        finally:
            try:
                if owns_manager:
                    self._record_manager_exit(exit_code=result)
            finally:
                self._release_quiesced_writer_guard(guard)
        return result

    def _publish_close(self, final, close_reasons) -> None:
        frozen = getattr(self, "_close_publish_stamps", None)
        if frozen is not None and self._frozen_replay_source_stamps() != frozen:
            raise RuntimeError("CLOSE_REPLAY_SOURCE_CHANGED_AFTER_CLEANUP")
        certified = getattr(getattr(self, "policy", None), "close_certification", False)
        strict = getattr(self, "strict_evidence", False)
        if strict or certified:
            published = _read_json(self.paths.root / "reports/final-report.json")
        if strict:
            if sealed_evidence_heads_v1(final["identity_audit"]) != published.get("evidence_prefix_heads"):
                raise ValueError("CLOSE_FINAL_EVIDENCE_PREFIX_CHANGED")
        metadata = {}
        if certified:
            files = certification.manifest.load(self.paths.root)
            cert = certification.evaluate(self.paths.root, self.contract, published, self.chains, files=files)
            if cert != published.get("certification"):
                raise ValueError("CLOSE_CERTIFICATION_CHANGED")
            metadata = {"certification": cert, "certification_verdict": cert["verdict"]}
            self._certification_failed = cert["verdict"] != "PASS"
            if self._certification_failed:
                close_reasons = [*close_reasons, certification.FAILED]
                _block_campaign_readiness(self.paths, certification.FAILED)
        _finalization_transition(self.paths, "CLOSED", status="COMPLETE", **metadata)
        _transition(
            self.paths, "CLOSED", manager_pid=os.getpid(),
            last_durable_evidence_at_utc=final["recorded_at_utc"],
            last_checkpoint_id=final["checkpoint_id"], reason_codes=close_reasons,
            closed_at_utc=utc_now(), replay_status=published["replay_status"] if certified else "MATCH", **metadata,
        )
        if metadata and not self._certification_failed:
            try:
                _complete_publication(self.paths, self.contract, recovering=False)
            except OSError as exc:
                # CLOSED is durable. Preserve the intent for recover-finalization.
                self._certification_failed = True
                print(f"CLOSE_PUBLICATION_PENDING:{exc}", file=sys.stderr)
                return
            # Publication is already terminal. An unavailable summary leaves the
            # durable pending blocker intact, never reopen a closed campaign.
            try:
                _campaign_readiness_summary(self.paths, final)
            except Exception as exc:
                print(f"READINESS_PUBLICATION_FAILED:{type(exc).__name__}:{exc}", file=sys.stderr)

    def _record_finalization_failure(self, exc: BaseException, *, manager_pid: int | None = None) -> None:
        # Both run and resume_close can get here after the atomic CLOSED write,
        # e.g. if the subsequent lifecycle journal append fails.
        if (_optional_json(self.paths.lifecycle) or {}).get("state") == "CLOSED":
            print(f"POST_CLOSE_PUBLICATION_FAILED:{type(exc).__name__}:{exc}", file=sys.stderr)
            return
        abandon_errors: dict[str, str] = {}
        for chain, worker in self.capture_workers.items():
            try:
                worker.abandon(timeout_seconds=self._close_wait(CAPTURE_WORKER_ABANDON_WAIT_SECONDS))
            except BaseException as error:
                abandon_errors[chain] = f"{type(error).__name__}: {error}"
        detail = {
            "phase": (_optional_json(self.paths.finalization) or {}).get("finalization_phase", "NOT_STARTED"),
            "exception_type": type(exc).__name__, "message": str(exc),
            "traceback": traceback.format_exc(), "timestamp_utc": utc_now(),
            "capture_worker_alive_at_cleanup": {
                chain: _capture_worker_alive(worker) for chain, worker in self.capture_workers.items()
            },
        }
        if abandon_errors:
            detail["capture_worker_abandon_errors"] = abandon_errors
        if getattr(self, "_close_anchor", None) and _retryable_close_error(exc):
            detail["close_retry_eligible"] = True
        metadata = {}
        if getattr(getattr(self, "policy", None), "close_certification", False):
            seal = getattr(self, "_stop_seal", None) or getattr(self, "_close_anchor", None) or {}
            proof = {"REPLAY_STARTED": "replay", "OUTCOME_RECONCILE_STARTED": "outcome_reconciliation"}.get(
                detail["phase"], detail["phase"])
            if "TEMPORAL" in str(exc):
                proof = "temporal"
            elif "IDENTITY" in str(exc) or "DUPLICATE_FINAL" in str(exc):
                proof = "identity"
            metadata["certification_verdict"] = "FAIL"
            metadata["certification"] = certification.receipt(
                self.contract, seal.get("cutoff_utc"), seal.get("seal_digest"),
                {proof: {"status": "FAIL", "cause": f"{type(exc).__name__}:{exc}"}},
            )
            detail.update(metadata)
        _atomic_json(self.paths.root / "reports/finalization-failure.json", detail)
        _finalization_transition(self.paths, detail["phase"], status="FAILED", error=detail, **metadata)
        try:
            self._stop_market()
        except BaseException:
            pass
        try:
            self._close_pipeline(clean=False)
        except BaseException:
            pass
        reasons = [str(exc) if str(exc) == "CLOCK_ROLLBACK_EXCEEDED_BOUND" else type(exc).__name__]
        if self._originals_blocked():
            reasons.append(ORIGINALS_REJECTED)
        _transition(self.paths, "FAILED", manager_pid=os.getpid() if manager_pid is None else manager_pid,
                    reason_codes=reasons, error=str(exc), **metadata)

    def _wait_for_pipeline_cycle(self, started: float) -> None:
        until = started + self.policy.cycle_interval_seconds
        watch = self.policy.admitted_token_watch
        if watch is None or watch.provider != COINGECKO_DEMO_PROVIDER or self.admitted_watch is None:
            remaining = until - time.monotonic()
            if remaining > 0:
                time.sleep(remaining)
            return

        # If a batch missed its minute slot because the preceding pipeline
        # cycle started later, revisit the durably paced queue during idle time.
        while self.admitted_watch.acquisition_open():
            remaining = until - time.monotonic()
            if remaining <= 0:
                break
            time.sleep(min(10, remaining))
            if time.monotonic() < until and self.admitted_watch.acquisition_open():
                self._write_admitted_watch_report()

    def run(self) -> int:
        self._assert_watch_provider()
        _verify_intake_admission_identity(self.paths, self.admission_profiles)
        guard = ProspectiveCampaignWriterGuardV1(self.paths.writer_lock)
        guard.acquire()
        try:
            if _has_close_intent(self.paths):
                raise ValueError("CAMPAIGN_ADMISSION_CLOSED_USE_RESUME_CLOSE")
        except BaseException:
            guard.release()
            raise
        failure: BaseException | None = None
        try:
            # Read before this process rewrites anything: the previous
            # manager's last heartbeat and the lifecycle state it left.
            restarted_at = utc_now()
            previous_heartbeat = read_heartbeat_v1(self.paths.root / "reports" / HEARTBEAT_FILENAME)
            previous_state = (_optional_json(self.paths.lifecycle) or {}).get("state")
            _transition(self.paths, "STARTING", manager_pid=os.getpid(), reason_codes=[])
            _atomic_json(self.paths.manager_pid, {
                "schema_version": SCHEMA_VERSION, "campaign_id": self.paths.campaign_id,
                "pid": os.getpid(), "started_at_utc": utc_now(),
                "process_create_time": _process_create_time(os.getpid()),
            })
            if self.policy.discard_sample_requests_per_hour is not None:
                enable_discard_sample(self.paths.root / REGISTER_FILENAME, self.paths.campaign_id,
                                      expected_version=discard_sample.contract_version(self.contract))
            elif self.policy.curve_supply_valuation:
                initialize_register(self.paths.root / REGISTER_FILENAME)
            self._start_market()
            self._wait_market_store()
            deadline = parse_utc(self.contract["deadline_utc"])
            startup = self._open_pipeline()
            startup_clock_deadline = time.monotonic() + PIPELINE_CLOCK_CATCHUP_MAX_SECONDS
            while isinstance(startup, Mapping) and startup.get("clock_behind"):
                if not self._wait_for_clock(startup_clock_deadline, stop_at=deadline):
                    self._startup_interrupted = True
                    break
                startup = self._pipeline_cycle(open_missing=True, full_report=True)
            self._record_restart(
                previous_heartbeat, previous_state=previous_state,
                restarted_at_utc=restarted_at,
            )
            if isinstance(startup, Mapping) and startup.get("stop_requested"):
                self._startup_interrupted = True
            if not getattr(self, "_startup_interrupted", False) and not self.paths.stop_request.exists():
                self._write_heartbeat()  # the cycle _open_pipeline just completed
                for worker in self.capture_workers.values():
                    worker.hold(timeout_seconds=CAPTURE_WORKER_HOLD_TIMEOUT_SECONDS)
                checkpoint = self._checkpoint()
                for worker in self.capture_workers.values():
                    worker.resume(timeout_seconds=CAPTURE_WORKER_HOLD_TIMEOUT_SECONDS)
                last_checkpoint = parse_utc(checkpoint["recorded_at_utc"])
                checkpoint_origin = parse_utc(self.contract["created_at_utc"])
                interval = self.policy.checkpoint_interval_seconds
                next_slot = (last_checkpoint - checkpoint_origin).total_seconds() // interval + 1
            close_reasons: list[str] = []
            cycle_clock_deadline = None
            while (not getattr(self, "_startup_interrupted", False)
                   and parse_utc(utc_now()) < deadline and not self.paths.stop_request.exists()):
                started = time.monotonic()
                prof = self._profiler()
                with prof.record("cycle"):
                    cycle = self._pipeline_cycle()
                    if (isinstance(cycle, Mapping) and cycle.get("stop_requested")) or self.paths.stop_request.exists():
                        break
                    clock_behind = isinstance(cycle, Mapping) and cycle.get("clock_behind")
                    with prof.stage("heartbeat"):
                        if not clock_behind:
                            self._write_heartbeat()
                    now = parse_utc(utc_now())
                    scheduled_due = (
                        (now - checkpoint_origin).total_seconds() >= next_slot * interval
                        if self.policy.bounded_live_checkpoints else (now - last_checkpoint).total_seconds() >= interval
                    )
                    checkpoint_due = self.paths.checkpoint_request.exists() or scheduled_due
                    if not checkpoint_due and not clock_behind:
                        with prof.stage("tail.table_count"):
                            final_snapshots = _table_count(
                                self.paths.feature_root / "feature-evidence.sqlite3",
                                "feature_evidence_snapshot_v1", "WHERE availability<>'PENDING'",
                            )
                        evidence_at = utc_now() if final_snapshots else None
                        # Keep the last checkpoint's persistent reasons (resource
                        # guards, rolling replay timeouts); only the evidence
                        # freshness reason is re-derived every cycle.
                        reasons = set(self._last_checkpoint_reasons) - {"NO_RECENT_DURABLE_EVIDENCE"}
                        if self._reference_failed():
                            reasons.add(REFERENCE_WORKER_FAILED)
                        if self._originals_blocked():
                            reasons.add(ORIGINALS_REJECTED)
                        if not evidence_at:
                            reasons.add("NO_RECENT_DURABLE_EVIDENCE")
                        with prof.stage("tail.transition"):
                            _transition(
                                self.paths, "DEGRADED" if reasons else "RUNNING",
                                manager_pid=os.getpid(),
                                last_durable_evidence_at_utc=evidence_at,
                                last_checkpoint_id=checkpoint["checkpoint_id"],
                                reason_codes=sorted(reasons),
                            )
                if clock_behind:
                    if cycle_clock_deadline is None:
                        cycle_clock_deadline = time.monotonic() + PIPELINE_CLOCK_CATCHUP_MAX_SECONDS
                    if not self._wait_for_clock(cycle_clock_deadline, stop_at=deadline):
                        break
                    continue
                if checkpoint_due:
                    request = _optional_json(self.paths.checkpoint_request)
                    with prof.record("checkpoint"):
                        published, drain = self._live_checkpoint(
                            started, full_audit=isinstance(request, Mapping) and request.get("full_audit") is True,
                        )
                        if drain and drain.get("clock_behind"):
                            if cycle_clock_deadline is None:
                                cycle_clock_deadline = time.monotonic() + PIPELINE_CLOCK_CATCHUP_MAX_SECONDS
                            if not self._wait_for_clock(cycle_clock_deadline, stop_at=deadline):
                                break
                            continue
                        if published is not None:
                            checkpoint = published
                            last_checkpoint = parse_utc(checkpoint["recorded_at_utc"])
                            if self.policy.bounded_live_checkpoints and scheduled_due:
                                next_slot = (max(now, last_checkpoint) - checkpoint_origin).total_seconds() // interval + 1
                            if request == _optional_json(self.paths.checkpoint_request):
                                self.paths.checkpoint_request.unlink(missing_ok=True)
                        resource_reasons = sorted(set(self._last_checkpoint_reasons) & {
                            "CAMPAIGN_DISK_BUDGET_EXCEEDED",
                            "MINIMUM_FREE_DISK_BREACHED",
                            "DISK_GROWTH_FORECAST_EXCEEDS_BUDGET",
                        })
                        if resource_reasons:
                            close_reasons = resource_reasons
                            _atomic_json(self.paths.stop_request, {
                                "requested_at_utc": utc_now(),
                                "requested_by": "RESOURCE_GUARD",
                                "reason_codes": resource_reasons,
                            })
                cycle_clock_deadline = None
                if not self.paths.stop_request.exists():
                    self._wait_for_pipeline_cycle(started)
            self._start_close_budget()
            if getattr(self, "_seal_on_drain", False):
                self._request_close(close_reasons)
            else:
                _finalization_transition(self.paths, "STOP_REQUESTED")
            _transition(self.paths, "STOPPING", manager_pid=os.getpid(), reason_codes=[])
            self._stop_market()
            final = self._run_finalization(close_reasons)
            self._publish_close(final, close_reasons)
            return 2 if getattr(self, "_certification_failed", False) else 0
        except BaseException as exc:
            failure = exc
            if isinstance(exc, TimeoutError) and str(exc) == "CLOSE_MARKET_SUPERVISOR_EXIT_PENDING":
                # Keep the durable close intent available for an uncharged retry.
                _transition(self.paths, "STOPPING", manager_pid=os.getpid(), reason_codes=[str(exc)])
                try:
                    self._close_pipeline(clean=False)
                except Exception:
                    pass
            else:
                self._record_finalization_failure(exc)
            return 1
        finally:
            # Written while the writer guard is still held, so a newly started
            # manager cannot have its fresh record overwritten.
            try:
                self._record_manager_exit(exit_code=1 if failure is not None else
                                           2 if getattr(self, "_certification_failed", False) else 0)
            except Exception as error:  # the run result must not be masked
                print(f"WARNING:MANAGER_EXIT_RECORD_FAILED:{error}", file=sys.stderr)
            self._release_quiesced_writer_guard(guard)
            if failure is not None:
                print(f"ERROR:{type(failure).__name__}:{failure}", file=sys.stderr)


def create_campaign_v1(
    campaign_id: str, policy: CampaignPolicyV1, *, repository_root: str | Path | None = None,
    code_head: str | None = None, created_at_utc: str | None = None,
    admission_digests: dict[str, str] | None = None,
    admission_material_change_bps: float | None = None,
    evidence_provenance_version: str | None = None,
) -> CampaignPathsV1:
    if policy.capture_market_originals:
        if policy.market_originals_version != originals.VERSION:
            raise ValueError("INVALID_MARKET_ORIGINALS_VERSION")
        originals.check_capacity(policy.duration_seconds, policy.reference_requests_per_hour)
    if evidence_provenance_version is not None:
        evidence_provenance_version_v1({EVIDENCE_PROVENANCE_KEY: evidence_provenance_version})
    if policy.close_certification and policy.finalization_timeout_seconds < certification.minimum_timeout(
        policy.replay_timeout_seconds
    ):
        raise ValueError("INSUFFICIENT_CLOSE_CERTIFICATION_BUDGET")
    _require_profiles_in_scope(policy, admission_digests or {})
    root = Path(repository_root or _repo_root()).resolve()
    frozen = None
    if admission_digests or admission_material_change_bps is not None:
        from m3m3.dashboard.admission_profiles_v1 import AdmissionProfileError, AdmissionProfileStoreV1

        if not admission_digests:
            raise AdmissionProfileError("Material change threshold requires an explicitly selected admission profile")
        store = AdmissionProfileStoreV1(root)
        frozen = {}
        for chain, digest in admission_digests.items():
            profile = store.version(digest)["profile"]
            frozen[chain] = {
                "chain": chain, "digest": digest, "profile": profile,
                **({"material_change_bps": admission_material_change_bps}
                   if admission_material_change_bps is not None else {}),
            }
            config = profile["chains"][chain]
            if chain == "solana" and ("state_rules" in config or any(
                rule["enabled"] and rule["field"] not in LEGACY_FIELDS for rule in config["filters"]
            )):
                frozen[chain]["market_fields"] = SEMANTICS
    paths = CampaignPathsV1.create(campaign_id, root)
    contract = campaign_contract_v1(
        paths, policy, created_at_utc=created_at_utc or utc_now(), code_head=code_head or _git_head(),
        admission_profiles=frozen,
        evidence_provenance_version=evidence_provenance_version,
    )
    _write_contract_once(paths, contract)
    if not paths.lifecycle.exists():
        _transition(paths, "STARTING", manager_pid=None, reason_codes=[])
    return paths


def _spawn_manager(paths: CampaignPathsV1) -> int:
    log = paths.root / "logs/manager.log"
    log.parent.mkdir(parents=True, exist_ok=True)
    stream = log.open("a", encoding="utf-8", newline="\n")
    command = [
        sys.executable, "-m", "m3m3.campaign.prospective_calibration_campaign_v1",
        "run", "--campaign-id", paths.campaign_id,
    ]
    kwargs: dict[str, Any] = {
        "cwd": paths.repository_root,
        "stdout": stream,
        "stderr": subprocess.STDOUT,
        "text": True,
    }
    if os.name == "nt":
        # CREATE_NEW_PROCESS_GROUP alone still leaves the manager in the
        # launching console/job lifetime.  DETACHED_PROCESS is required for a
        # campaign intentionally outliving the short-lived ``start`` command.
        kwargs["creationflags"] = (
            subprocess.CREATE_NEW_PROCESS_GROUP
            | subprocess.CREATE_NO_WINDOW
            | subprocess.DETACHED_PROCESS
        )
    try:
        process = subprocess.Popen(command, **kwargs)
    finally:
        # Popen duplicates the handle for the child.  The CLI must not retain
        # its own writer handle for the lifetime of a multi-day campaign.
        stream.close()
    return int(process.pid)


def solana_rpc_endpoint_v1() -> tuple[str | None, str]:
    """Return the configured Solana RPC endpoint and a secret-free label.

    The URL may embed an API key, so only the label is ever reported.
    """
    endpoint = os.getenv("SOLANA_RPC_URL", "").strip()
    return (endpoint, "custom") if endpoint else (None, "public_default")


NON_RESUMABLE_CLASSIFICATIONS = frozenset({"INVALID", "ABORTED"})


def _has_close_intent(paths: CampaignPathsV1) -> bool:
    return paths.stop_seal.exists() or (
        paths.finalization.exists() and _read_json(paths.finalization).get("close_protocol") == CLOSE_INTENT_PROTOCOL
    )


def assert_resumable_v1(paths: CampaignPathsV1, status: Mapping[str, Any]) -> None:
    """Refuse to resume runs that can no longer yield valid scientific evidence.

    A FAILED, CLOSED or operator-classified INVALID/ABORTED campaign must never
    be resumed; a new campaign-id is required instead.
    """
    if status["live"]:
        raise ValueError("campaign is already live")
    if status["state"] == "CLOSED":
        raise ValueError("closed campaigns cannot be resumed")
    if status["state"] == "FAILED":
        raise ValueError("failed campaigns cannot be resumed; start a new campaign-id")
    if _has_close_intent(paths):
        raise ValueError("CAMPAIGN_ADMISSION_CLOSED_USE_RESUME_CLOSE")
    classification = _optional_json(paths.classification)
    if classification is None and paths.classification.exists():
        raise ValueError("campaign classification is unreadable; refusing to resume")
    verdict = str((classification or {}).get("classification", "")).upper()
    if verdict in NON_RESUMABLE_CLASSIFICATIONS:
        raise ValueError(f"{verdict.lower()} campaigns cannot be resumed; start a new campaign-id")


def campaign_status_v1(paths: CampaignPathsV1) -> dict[str, Any]:
    contract = _read_campaign_contract(paths.contract) if paths.contract.is_file() else None
    lifecycle = _read_json(paths.lifecycle) if paths.lifecycle.is_file() else None
    manager = _read_json(paths.manager_pid) if paths.manager_pid.is_file() else {}
    state = "UNKNOWN" if lifecycle is None else str(lifecycle.get("state", "UNKNOWN"))
    live = False
    checkpoint = _load_checkpoint(paths, paths.checkpoint_latest)
    chains = _contract_chains(contract or {})
    fields = certification.status_fields(paths.root, contract or {}, lifecycle or {}, chains)
    blockers, reasons = _readiness_evidence(paths, checkpoint, lifecycle or {}, chains, fields=fields,
                                            contract=contract or {})
    try:
        readiness = _optional_json(paths.readiness_root / "campaign-readiness.json")
    except RecursionError:
        readiness = None
    blockers = sorted({*blockers, *_readiness_blockers(readiness)})
    if state in {"STARTING", "RUNNING", "DEGRADED", "STOPPING"}:
        pid = manager.get("pid")
        live = _pid_alive(pid) and (
            manager.get("process_create_time") is None
            or _process_create_time(pid) == manager["process_create_time"]
        )
        if not live:
            reasons.append("MANAGER_NOT_RUNNING")
        evidence = None if lifecycle is None else lifecycle.get("last_durable_evidence_at_utc")
        if state == "RUNNING":
            if not evidence or (parse_utc(utc_now()) - parse_utc(evidence)).total_seconds() > LIVE_EVIDENCE_MAX_AGE_SECONDS:
                live = False
                reasons.append("NO_RECENT_DURABLE_EVIDENCE")
    return {
        "schema_version": SCHEMA_VERSION,
        "campaign_id": paths.campaign_id,
        "state": state,
        "live": live,
        "reason_codes": sorted(set(reasons + ([] if lifecycle is None else lifecycle.get("reason_codes", [])))),
        "manager_pid": manager.get("pid"),
        "manager_termination": measure_manager_termination_v1(manager) if manager else None,
        "contract": contract,
        "lifecycle": lifecycle,
        "checkpoint": checkpoint,
        "readiness_blockers": blockers,
        **fields,
        # Additive: restart/gap records written by resumed managers.
        "restarts": restart_summary_v1(paths.root / "reports"),
    }


def _complete_publication(paths, contract, *, recovering):
    """Publish only the carriers committed before the CLOSED transition."""
    root = paths.root
    manifest = certification.manifest
    pending = root / manifest.INTENT
    target = root / manifest.PUBLICATION
    deadline = time.monotonic() + 5.0
    delay = 0.05
    while True:
        try:
            lifecycle = _read_json(paths.lifecycle)
            envelope = manifest.publication(root, lifecycle["certification"])
            if not manifest.matches_intent(root, _read_json(pending), envelope):
                raise ValueError("CHANGED:PUBLICATION_CARRIERS")
            # Recovery is exceptional and can afford a second pass over every
            # byte. Never bless a same-size edit with a restored timestamp.
            for full in ((False, True) if recovering else (False,)):
                error = certification.verification_error(
                    root, contract, lifecycle, paths.chains, full=full, publication=envelope,
                )
                if error:
                    raise ValueError(error)
            _atomic_json(target, envelope)
            break
        except OSError:
            left = deadline - time.monotonic()
            if left <= 0:
                raise
            time.sleep(min(delay, left))
            if time.monotonic() >= deadline:
                raise
            delay = min(0.5, delay * 2)
    try:
        pending.unlink()
    except OSError as exc:
        print(f"CLOSE_PUBLICATION_INTENT_CLEANUP_FAILED:{exc}", file=sys.stderr)


def recover_stopping_campaign_v1(paths: CampaignPathsV1) -> dict[str, Any]:
    """Finish an interrupted certified publication or fail a stranded close."""
    if _has_close_intent(paths):
        with ProspectiveCampaignWriterGuardV1(paths.writer_lock):
            return _recover_stopping_campaign(paths)
    return _recover_stopping_campaign(paths)


def _recover_stopping_campaign(paths: CampaignPathsV1) -> dict[str, Any]:
    lifecycle = _optional_json(paths.lifecycle) or {}
    if lifecycle.get("state") == "CLOSED" and lifecycle.get("certification_verdict") == "PASS":
        contract = _read_campaign_contract(paths.contract)
        publication = paths.root / certification.manifest.PUBLICATION
        if publication.exists():
            error = certification.verification_error(paths.root, contract, lifecycle, paths.chains, full=False)
            if error:
                raise ValueError(error)
        else:
            pending = paths.root / certification.manifest.INTENT
            if not pending.is_file():
                raise ValueError("CHANGED:MISSING_PUBLICATION_INTENT")
            try:
                _complete_publication(paths, contract, recovering=True)
            except (ValueError, KeyError, TypeError, FileNotFoundError) as exc:
                # A missing carrier is evidence loss. A transient lock on
                # publication leaves the original intent available for retry.
                _atomic_json(pending, {**(_optional_json(pending) or {}), "failure": str(exc)})
                raise ValueError(f"CLOSE_PUBLICATION_REFUSED:{exc}") from exc
            checkpoint = _load_checkpoint(paths, paths.checkpoint_latest)
            if checkpoint is not None:
                _campaign_readiness_summary(paths, checkpoint)
    if lifecycle.get("state") in {"CLOSED", "FAILED"}:
        return lifecycle
    if _pid_alive(lifecycle.get("manager_pid")):
        raise ValueError("campaign manager is still alive")
    finalization = _optional_json(paths.finalization) or {}
    phase = finalization.get("finalization_phase", "STOP_REQUESTED")
    if lifecycle.get("state") != "STOPPING" and finalization.get("finalization_status") != "RUNNING":
        raise ValueError("campaign is not finalizing")
    message = "STOPPING_TIMEOUT" if phase in {"STOP_REQUESTED", "DRAIN_STARTED"} else "FINALIZATION_MANAGER_EXITED"
    detail = {
        "phase": phase,
        "exception_type": "TimeoutError", "message": message,
        "traceback": "manager unavailable while finalization remained active",
        "timestamp_utc": utc_now(),
    }
    _atomic_json(paths.root / "reports/finalization-failure.json", detail)
    _finalization_transition(paths, detail["phase"], status="FAILED", error=detail)
    return _transition(
        paths, "FAILED", manager_pid=lifecycle.get("manager_pid"),
        reason_codes=[message], error=message,
    )


def _wait_for_state(paths: CampaignPathsV1, states: set[str], timeout: float) -> dict[str, Any]:
    started = time.monotonic()
    while time.monotonic() - started < timeout:
        status = campaign_status_v1(paths)
        if status["state"] in states:
            return status
        time.sleep(0.25)
    raise TimeoutError(f"campaign state timeout:{','.join(sorted(states))}")


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="prospective-calibration-campaign")
    commands = parser.add_subparsers(dest="command", required=True)
    start = commands.add_parser("start")
    start.add_argument("--campaign-id")
    start.add_argument("--chains", choices=SOLANA_ONLY, help="opt into a Solana-only shadow campaign")
    start.add_argument("--candidate-register", action="store_true",
                       help="journal discovery, acquisition and admission dispositions")
    start.add_argument("--curve-supply-valuation", action="store_true",
                       help="enable confirmed mint-supply fallback for Solana launch curves in shadow")
    start.add_argument("--reference-outcomes", action="store_true",
                       help="collect Solana fixed-pool outcome prices (default one request per minute)")
    start.add_argument("--reference-requests-per-minute", type=int, choices=range(1, 6),
                       help="enable Solana reference outcomes with this request budget per minute")
    start.add_argument("--reference-scheduler", choices=("v1", "v2"), default="v1",
                       help="opt in to the v2 Solana shadow reference scheduler")
    start.add_argument("--reference-requests-per-hour", type=int, metavar=f"1..{MAX_REQUESTS_PER_HOUR}",
                       help=f"v2 Solana reference request budget per hour (default {DEFAULT_REQUESTS_PER_HOUR})")
    start.add_argument("--capture-market-originals", action="store_true",
                       help="store pools/multi bodies, reject boolean marks and measure channel bytes (v2)")
    start.add_argument("--liquidity-loss-verification", action="store_true",
                       help="verify zero-liquidity exit points within the shadow scheduler v2 budget")
    start.add_argument("--liquidity-adjudication", action="store_true",
                       help="separate provider zero labels from migration-aware economic coverage")
    start.add_argument("--prioritize-reference-liquidity", action="store_true",
                       help="give admitted fixed-exit verification priority over diagnostic requests")
    start.add_argument("--close-certification", action="store_true",
                       help="require all shadow close proofs and at least 32s modeled sample time "
                            "(minimum 1327s finalization with the default replay tail)")
    start.add_argument("--bounded-live-checkpoints", action="store_true",
                       help="run rotating live SQLite scans outside the checkpoint publication slice")
    start.add_argument("--discard-sample", action="store_true",
                       help="enable the register and Solana reference outcomes for a shadow discard sample")
    start.add_argument("--discard-sample-expanded", action="store_true",
                       help="use the 24-hour discard draw rates and give fixed primary points strict batch priority")
    start.add_argument("--discard-sample-requests-per-hour", type=int, choices=range(61), metavar="0..60",
                       help=f"cap sample-only requests within the reference budget "
                            f"(default {discard_sample.DEFAULT_REQUESTS_PER_HOUR}; 0 piggyback only)")
    start.add_argument("--evidence-provenance-version", choices=(EVIDENCE_PROVENANCE_VERSION_V1,))
    start.add_argument("--duration-seconds", type=float, default=DEFAULT_DURATION_SECONDS)
    # None means: local settings (config/local/settings.json), then built-in default.
    start.add_argument("--cycle-interval", type=float)
    start.add_argument("--checkpoint-interval", type=float)
    start.add_argument("--finalization-timeout-seconds", type=float,
                       help=f"global close budget in seconds (30..{MAX_FINALIZATION_TIMEOUT_SECONDS})")
    start.add_argument("--close-integrity-workers", type=int, choices=(1, 2, 4),
                       help="freeze the number of integrity workers used at close")
    start.add_argument("--close-reuse-rolling-proofs", action="store_true", default=None,
                       help="require content-bound rolling proofs for close reuse")
    start.add_argument("--gmgn-mode", choices=("auto", "enabled", "disabled"))
    start.add_argument("--max-observations-per-cycle", type=int, help="outcome capture attempts per cycle per chain")
    start.add_argument("--max-scheduled-pending", type=int, help="pending capture-task threshold for discovery per chain")
    start.add_argument("--max-runtime-queued-triggers", type=int,
                       help="hard pending decision limit per chain, disabled when unset")
    start.add_argument("--signal-validity-seconds", type=int, help="maximum age of a pending decision signal, disabled when unset")
    start.add_argument("--foreground", action="store_true")
    start.add_argument("--admitted-token-watch", choices=(COINGECKO_DEMO_PROVIDER,),
                       help="enable shadow price follow-up for in-scope chains with admission profiles")
    start.add_argument("--admission-material-change-bps", type=float,
                       help="minimum market or liquidity change for admitted snapshots (default every snapshot)")
    for chain in CHAINS:
        start.add_argument(
            f"--admission-profile-{chain}", metavar="SHA256",
            help=f"opt {chain} into an exact saved admission profile digest (default off)",
        )
    for name in ("run", "status", "checkpoint", "stop", "resume", "recover-finalization", "resume-close"):
        command = commands.add_parser(name)
        command.add_argument("--campaign-id", required=True)
        if name in {"stop", "checkpoint", "resume"}:
            command.add_argument("--wait-seconds", type=float, default=60.0)
        if name == "checkpoint":
            command.add_argument("--full-audit", action="store_true", help="audit all SQLite stores and pending evidence")
        if name == "resume-close":
            command.add_argument("--repository-root", type=Path)
    return parser


def rolling_replay_cadence_error_v1(policy: CampaignPolicyV1) -> str | None:
    """Refuse a start whose checkpoints could never run a rolling replay segment.

    Rolling replay advances only at checkpoints; with an interval at or above
    the duration the close would replay the whole run inside its budget.
    """
    if policy.checkpoint_interval_seconds < policy.duration_seconds:
        return None
    return (
        f"checkpoint interval {policy.checkpoint_interval_seconds:g}s must be below the "
        f"duration {policy.duration_seconds:g}s so rolling replay runs during the campaign; "
        "pass --checkpoint-interval (e.g. 1800 for a 24h run)"
    )


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    if args.command == "start":
        if args.chains == "solana" and args.admission_profile_robinhood is not None:
            _parser().error("--admission-profile-robinhood is outside --chains solana")
        if args.close_certification and (not args.discard_sample or args.reference_scheduler != "v2"
                                         or not args.evidence_provenance_version or not args.admission_profile_solana):
            _parser().error("--close-certification requires --discard-sample, --reference-scheduler v2, "
                            "--evidence-provenance-version and --admission-profile-solana")
        if args.discard_sample_requests_per_hour is not None and not args.discard_sample:
            _parser().error("--discard-sample-requests-per-hour requires --discard-sample")
        if args.discard_sample_expanded and (
            not args.discard_sample or args.reference_scheduler != "v2"
            or (args.reference_requests_per_hour or DEFAULT_REQUESTS_PER_HOUR) > 120
        ):
            _parser().error("--discard-sample-expanded requires --discard-sample, scheduler v2 and at most 120 reference requests per hour")
        if args.reference_scheduler == "v2" and args.reference_requests_per_minute is not None:
            _parser().error("--reference-requests-per-minute requires --reference-scheduler v1")
        if args.capture_market_originals and args.reference_scheduler != "v2":
            _parser().error("--capture-market-originals requires --reference-scheduler v2")
        if args.liquidity_loss_verification and args.reference_scheduler != "v2":
            _parser().error("--liquidity-loss-verification requires --reference-scheduler v2")
        if args.liquidity_adjudication and not args.liquidity_loss_verification:
            _parser().error("--liquidity-adjudication requires --liquidity-loss-verification")
        if args.prioritize_reference_liquidity and not args.liquidity_loss_verification:
            _parser().error("--prioritize-reference-liquidity requires --liquidity-loss-verification")
        if args.reference_requests_per_hour is not None and (
            args.reference_scheduler != "v2" or not 1 <= args.reference_requests_per_hour <= MAX_REQUESTS_PER_HOUR
        ):
            _parser().error(f"--reference-requests-per-hour requires --reference-scheduler v2 and 1..{MAX_REQUESTS_PER_HOUR}")
        campaign_id = args.campaign_id or f"calibration-v1-{datetime.now(timezone.utc).strftime('%Y%m%d-%H%M%S')}"
        from .local_settings_v1 import LocalSettingsStoreV1

        explicit = {
            "cycle_interval_seconds": args.cycle_interval,
            "checkpoint_interval_seconds": args.checkpoint_interval,
            "finalization_timeout_seconds": args.finalization_timeout_seconds,
            "close_integrity_workers": args.close_integrity_workers,
            "close_reuse_rolling_proofs": args.close_reuse_rolling_proofs,
            "gmgn_mode": args.gmgn_mode,
            "max_observations_per_cycle": args.max_observations_per_cycle,
            "max_scheduled_pending": args.max_scheduled_pending,
            "signal_validity_seconds": args.signal_validity_seconds,
            "max_runtime_queued_triggers": args.max_runtime_queued_triggers,
        }
        try:
            overrides = LocalSettingsStoreV1(_repo_root()).campaign_policy_overrides()
        except ValueError as error:
            print(json.dumps({"error": "INVALID_CAMPAIGN_SETTINGS", "message": str(error)}), file=sys.stderr)
            return 2
        overrides.update({key: value for key, value in explicit.items() if value is not None})
        policy = CampaignPolicyV1(
            duration_seconds=args.duration_seconds,
            chains=SOLANA_ONLY if args.chains == "solana" else CHAINS,
            reference_scheduler=args.reference_scheduler,
            reference_requests_per_hour=args.reference_requests_per_hour,
            reference_requests_per_minute=args.reference_requests_per_minute or (
                1 if args.reference_scheduler == "v1" and (args.reference_outcomes or args.discard_sample) else None
            ),
            candidate_register=args.candidate_register or args.discard_sample or args.curve_supply_valuation,
            curve_supply_valuation=args.curve_supply_valuation,
            discard_sample_expanded=args.discard_sample_expanded,
            capture_market_originals=args.capture_market_originals,
            liquidity_loss_verification=args.liquidity_loss_verification,
            liquidity_adjudication=args.liquidity_adjudication,
            prioritize_reference_liquidity=args.prioritize_reference_liquidity,
            bounded_live_checkpoints=args.bounded_live_checkpoints,
            close_certification=args.close_certification,
            discard_sample_requests_per_hour=(
                args.discard_sample_requests_per_hour if args.discard_sample_requests_per_hour is not None
                else discard_sample.DEFAULT_REQUESTS_PER_HOUR
            ) if args.discard_sample else None,
            **overrides,
            _capture_limits_explicit="max_observations_per_cycle" in overrides or "max_scheduled_pending" in overrides,
        )
        if args.admitted_token_watch == COINGECKO_DEMO_PROVIDER:
            policy = replace(policy, admitted_token_watch=AdmittedTokenWatchPolicyV1(
                cadence_seconds=60,
                batch_size=COINGECKO_DEMO_BATCH_SIZE,
                shared_requests_per_minute=2,
                discovery_reserved_per_minute=0,
                max_requests_total=min(COINGECKO_DEMO_CREDIT_LIMIT, 2 * ceil(policy.duration_seconds / 60)),
                cooldown_seconds=60,
                provider=COINGECKO_DEMO_PROVIDER,
            ))
        minimum = certification.minimum_timeout(policy.replay_timeout_seconds)
        if policy.close_certification and policy.finalization_timeout_seconds < minimum:
            _parser().error(
                f"--close-certification requires --finalization-timeout-seconds >= {minimum:g} "
                f"for at least {certification.MIN_SAMPLE_SECONDS}s of sample time after allowing "
                f"{certification.PRE_SAMPLE_SECONDS}s before sampling, {policy.replay_timeout_seconds:g}s replay, "
                f"{certification.COVERAGE_SECONDS}s coverage and {certification.CLEANUP_FLOOR_SECONDS}s cleanup"
            )
        cadence_error = rolling_replay_cadence_error_v1(policy)
        if cadence_error is not None:
            print(json.dumps({"error": "CHECKPOINT_INTERVAL_NOT_BELOW_DURATION", "message": cadence_error}), file=sys.stderr)
            return 2
        admission_digests = {
            chain: digest for chain in CHAINS
            if (digest := getattr(args, f"admission_profile_{chain}")) is not None
        }
        from m3m3.dashboard.admission_profiles_v1 import AdmissionProfileError

        if args.admitted_token_watch == COINGECKO_DEMO_PROVIDER:
            if admission_digests.keys() != set(policy.chains):
                print(
                    "ERROR:ADMITTED_TOKEN_WATCH:choose an admission profile for "
                    + ("both chains" if policy.chains == CHAINS else "Solana"), file=sys.stderr,
                )
                return 2
            try:
                CoinGeckoDemoPriceProviderV1.from_local_settings(_repo_root())
            except (OSError, ValueError):
                print("ERROR:ADMITTED_TOKEN_WATCH:configure COINGECKO_DEMO_API_KEY", file=sys.stderr)
                return 2
        try:
            admission_options = {}
            if admission_digests:
                admission_options["admission_digests"] = admission_digests
            if args.admission_material_change_bps is not None:
                admission_options["admission_material_change_bps"] = args.admission_material_change_bps
            if args.evidence_provenance_version is not None:
                admission_options["evidence_provenance_version"] = args.evidence_provenance_version
            paths = create_campaign_v1(campaign_id, policy, **admission_options)
        except originals.CapacityError as error:
            print(f"ERROR:{error}", file=sys.stderr)
            return 2
        except AdmissionProfileError as error:
            print(f"ERROR:ADMISSION_PROFILE:{error}", file=sys.stderr)
            return 2
        if args.foreground:
            return ProspectiveCalibrationCampaignV1(paths, policy).run()
        pid = _spawn_manager(paths)
        status = _wait_for_state(paths, {"RUNNING", "DEGRADED", "FAILED"}, 180.0)
        print(json.dumps({**status, "spawned_pid": pid}, sort_keys=True, indent=2))
        return 0 if status["state"] in {"RUNNING", "DEGRADED"} else 2
    if args.command == "resume-close":
        paths = CampaignPathsV1.create(args.campaign_id, args.repository_root)
        try:
            return ProspectiveCalibrationCampaignV1(paths).resume_close()
        except (OSError, RuntimeError, ValueError) as error:
            print(f"ERROR:{type(error).__name__}:{error}", file=sys.stderr)
            return 1
    paths = CampaignPathsV1.create(args.campaign_id)
    if args.command == "recover-finalization":
        try:
            recovered = recover_stopping_campaign_v1(paths)
        except (ValueError, OSError) as exc:
            print(f"ERROR:{exc}", file=sys.stderr)
            return 2
        print(json.dumps(recovered, sort_keys=True, indent=2))
        return 0
    if args.command == "run":
        return ProspectiveCalibrationCampaignV1(paths).run()
    if args.command == "status":
        status = campaign_status_v1(paths)
        print(json.dumps(status, sort_keys=True, indent=2))
        if (status["state"] in {"DEGRADED", "FAILED"} or status["readiness_blockers"]
                or status["state"] in {"STARTING", "RUNNING", "STOPPING"} and not status["live"]
                or {"CHECKPOINT_INVALID", "LIFECYCLE_CHECKPOINT_MISSING"}.intersection(status["reason_codes"])):
            return 2
        return 0
    if args.command == "checkpoint":
        before = _load_checkpoint(paths, paths.checkpoint_latest) or {}
        _atomic_json(paths.checkpoint_request, {"requested_at_utc": utc_now(), "requested_by": "CLI",
                                              "full_audit": args.full_audit})
        status = _wait_for_checkpoint_change(paths, before.get("checkpoint_id"), args.wait_seconds,
                                             full_audit=args.full_audit)
        print(json.dumps(status, sort_keys=True, indent=2))
        return 0
    if args.command == "stop":
        _atomic_json(paths.stop_request, {"requested_at_utc": utc_now(), "requested_by": "CLI"})
        status = _wait_for_state(paths, {"CLOSED", "FAILED"}, args.wait_seconds)
        print(json.dumps(status, sort_keys=True, indent=2))
        return 0 if status["state"] == "CLOSED" else 2
    assert_resumable_v1(paths, campaign_status_v1(paths))
    contract = _read_campaign_contract(paths.contract)
    if evidence_provenance_version_v1(contract) is not None and _git_head() != contract["code_head"]:
        raise ValueError("EVIDENCE_PROVENANCE_CODE_HEAD_MISMATCH")
    policy = _policy_from_contract(contract)
    _verify_intake_admission_identity(paths, _campaign_admission(paths, contract, policy))
    paths.stop_request.unlink(missing_ok=True)
    pid = _spawn_manager(paths)
    resumed = _wait_for_state(paths, {"RUNNING", "DEGRADED", "FAILED"}, args.wait_seconds)
    print(json.dumps({**resumed, "spawned_pid": pid}, sort_keys=True, indent=2))
    return 0 if resumed["state"] in {"RUNNING", "DEGRADED"} else 2


def _wait_for_checkpoint_change(
    paths: CampaignPathsV1, previous: str | None, timeout: float, *, full_audit: bool = False,
) -> dict[str, Any]:
    started = time.monotonic()
    while time.monotonic() - started < timeout:
        value = _load_checkpoint(paths, paths.checkpoint_latest)
        if value and value.get("checkpoint_id") != previous and (
            not full_audit or value.get("sqlite_integrity_rotation_next", 0) is None
        ):
            return value
        time.sleep(0.25)
    raise TimeoutError("checkpoint request timed out")


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())


__all__ = [
    "CHECKPOINT_SCHEMA", "SCHEMA_VERSION", "CampaignPathsV1", "CampaignPolicyV1",
    "ProspectiveCalibrationCampaignV1", "build_checkpoint_v1", "campaign_contract_v1",
    "recover_stopping_campaign_v1",
    "campaign_status_v1", "create_campaign_v1", "main",
]
