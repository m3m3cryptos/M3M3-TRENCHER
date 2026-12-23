"""Bounded, shadow-only V6.8.1 decision runtime."""
from __future__ import annotations

import ast
import argparse
from dataclasses import dataclass, field, replace
from collections import deque
from contextlib import closing
from datetime import datetime, timedelta, timezone
import hashlib
import inspect
import json
import math
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import time
from typing import Any, Callable, Iterable, Mapping
from uuid import uuid4

import psutil

from m3m3.campaign.prospective_decision_drain_v1 import (
    read_final_trigger_frontier_v1,
)
from m3m3.decision.adapters.common_v1 import SignalEvaluationIdentityV1
from m3m3.decision.decision_policy_v1 import DecisionPolicyV1
from m3m3.decision.evidence_provenance_contract_v1 import EVIDENCE_PROVENANCE_VERSION_V1
from m3m3.decision.fast_decision_gate_v1 import decide_fast_v1
from m3m3.decision.materializers.signal_materialization_v1 import (
    MATERIALIZED_COMPONENTS_V1, SIGNAL_MATERIALIZATION_VERSION_V1,
    SignalMaterializationRepositoriesV1,
    materialize_signal_sources_v1,
)
from m3m3.decision.reflex_risk_gate_v1 import decide_risk_v1
from m3m3.decision.risk_contract_v1 import (
    MarketRiskContextV1, PortfolioRiskContextV1, PositionRiskContextV1,
    RiskContextStatusV1, RiskGateInputV1, RiskMissingFieldV1,
    SystemRiskContextV1,
)
from m3m3.decision.risk_policy_v1 import RiskPolicyV1
from m3m3.decision.shadow_decision_ledger_contract_v1 import (
    ShadowDecisionLedgerContradictionV1,
    ShadowDecisionLedgerContentV1,
    ShadowDecisionLedgerVerificationStatusV1,
    build_shadow_decision_ledger_content_v1,
)
from m3m3.decision.shadow_decision_runtime_contract_v1 import (
    SHADOW_DECISION_RUNTIME_SCHEMA_V1, ShadowDecisionFailureCodeV1,
    ShadowDecisionHealthWarningCodeV1, ShadowDecisionPipelineStateV1,
    ShadowDecisionRuntimeCrashV1, ShadowDecisionRuntimeErrorV1,
    ShadowDecisionRuntimePolicyV1, ShadowDecisionRuntimeSafetyErrorV1,
    ShadowDecisionTriggerV1, shadow_decision_evaluation_id_v1, signal_age_v1,
    load_rejection_receipt_v1, signal_expiration_receipt_v1,
)
from m3m3.decision.signal_contract_v1 import canonical_digest, canonical_json, canonical_utc, parse_utc
from m3m3.decision.signal_fusion_v1 import fuse_signals
from m3m3.decision.signal_policy_v1 import SignalFusionPolicyV1
from m3m3.decision.source_binding_v1 import SOURCE_BINDING_VERSION, bind_signal_sources_v1
from m3m3.storage.shadow_decision_ledger_v1 import (
    ShadowDecisionLedgerStoreV1,
)
from m3m3.storage.shadow_decision_runtime_state_v1 import (
    ShadowDecisionRuntimeStateErrorV1, ShadowDecisionRuntimeStateStoreV1,
)
from m3m3.storage.sqlite_bounded_v1 import bounded_chunks_v1, placeholders_v1
from m3m3.storage.signal_source_history_v1 import (
    SignalSourceHistoryReaderV1, SignalSourceHistoryRecordV1,
)
from m3m3.runtime.supervisor import RuntimeLock
from m3m3.core.atomic_replace_v1 import replace_with_retry
from m3m3.campaign.cycle_profile_v1 import DecisionTimingRecorderV1, StageLapV1


EXECUTION_ENABLED = False
SHADOW_ONLY = True
DECISION_EVIDENCE_MANIFEST_SCHEMA_V1 = "m3m3-decision-evidence-manifest/v1"
TELEMETRY_SCHEMA_V1 = "m3m3-shadow-decision-runtime-telemetry/v1"
WARNING_SCHEMA_V1 = "m3m3-shadow-decision-runtime-warning/v1"

_FORBIDDEN_TOKENS = (
    "signer", "privatekey", "secretkey", "signtransaction", "submit",
    "sendtransaction", "sendrawtransaction", "broadcast", "swap", "buy",
    "sell", "order", "transactionbuilder", "executionengine",
    "executionwallet", "reservecapital", "executionintent",
)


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


def validate_decision_runtime_root_v1(
    path: str | Path, *, allow_test_root: bool = False,
) -> Path:
    root = Path(path).resolve()
    if allow_test_root:
        if root == Path(root.anchor):
            raise ValueError("test runtime root cannot be a filesystem root")
        return root
    allowed = (_repo_root() / "data" / "shadow" / "decision_runtime" / "v6_8_1").resolve()
    if root == allowed or not _within(root, allowed):
        raise ValueError("decision runtime root requires a v6_8_1 run-id subdirectory")
    if root.exists() and not root.is_dir():
        raise ValueError("decision runtime root must be a directory")
    return root


def _prohibited_name(name: str) -> bool:
    compact = "".join(character for character in name.lower() if character.isalnum())
    return any(token in compact for token in _FORBIDDEN_TOKENS)


def assert_no_forbidden_execution_capability_v1(*surfaces: object) -> None:
    """Use static lookup so a malicious property is never evaluated."""
    for surface in surfaces:
        for name in dir(surface):
            if not _prohibited_name(name):
                continue
            try:
                member = inspect.getattr_static(surface, name)
            except AttributeError:
                continue
            if member is not None:
                raise ShadowDecisionRuntimeSafetyErrorV1(
                    ShadowDecisionHealthWarningCodeV1.FORBIDDEN_EXECUTION_CAPABILITY.value
                )


def assert_runtime_import_surface_safe_v1() -> None:
    """Fail if this runtime module gains an import from an execution namespace."""
    tree = ast.parse(Path(__file__).read_text(encoding="utf-8"))
    imported = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            imported.append(node.module)
    if any(_prohibited_name(name) for name in imported):
        raise ShadowDecisionRuntimeSafetyErrorV1(
            ShadowDecisionHealthWarningCodeV1.FORBIDDEN_EXECUTION_CAPABILITY.value
        )


def _atomic_json(path: Path, value: dict[str, Any]) -> None:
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


def _append_jsonl(path: Path, value: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8", newline="\n") as stream:
        stream.write(json.dumps(
            value, sort_keys=True, separators=(",", ":"), allow_nan=False,
        ) + "\n")
        stream.flush()
        os.fsync(stream.fileno())


def _code_head() -> str:
    try:
        return subprocess.run(
            ["git", "rev-parse", "HEAD"], cwd=_repo_root(), check=True,
            capture_output=True, text=True, timeout=10,
        ).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return "UNAVAILABLE"


@dataclass(frozen=True)
class ShadowDecisionRuntimePathsV1:
    root: Path
    state_db: Path
    ledger_db: Path
    telemetry: Path
    warnings: Path
    start: Path
    lifecycle: Path
    pid: Path
    final_report: Path
    writer_lock: Path

    @classmethod
    def create(
        cls, root: str | Path, *, allow_test_root: bool = False,
    ) -> "ShadowDecisionRuntimePathsV1":
        value = validate_decision_runtime_root_v1(root, allow_test_root=allow_test_root)
        return cls(
            value, value / "state" / "runtime.sqlite3",
            value / "ledger" / "shadow-decisions.sqlite3",
            value / "telemetry" / "snapshots.jsonl",
            value / "telemetry" / "warnings.jsonl",
            value / "process" / "start.json",
            value / "process" / "lifecycle.json",
            value / "process" / "pid.json",
            value / "reports" / "final-report.json",
            value / "process" / "runtime.writer.lock",
        )


@dataclass(frozen=True)
class DecisionTriggerSourceSnapshotV1:
    """One SQLite read snapshot containing triggers and their closed frontier."""

    triggers: tuple[ShadowDecisionTriggerV1, ...]
    frontier: dict[str, Any] | None


@dataclass(frozen=True)
class ShadowDecisionRiskContextsV1:
    system: SystemRiskContextV1 | None
    portfolio: PortfolioRiskContextV1 | None
    market: MarketRiskContextV1 | None
    position: PositionRiskContextV1 | None
    status: RiskContextStatusV1 = RiskContextStatusV1.COMPLETE
    missing_fields: tuple[RiskMissingFieldV1, ...] = ()
    context_id: str | None = None
    available_at_utc: str | None = None
    source_version: str | None = None
    known_fields: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not isinstance(self.status, RiskContextStatusV1):
            object.__setattr__(self, "status", RiskContextStatusV1(self.status))
        if self.system is not None and not isinstance(self.system, SystemRiskContextV1):
            raise ValueError("validated system risk context required")
        if self.system is not None and self.system.execution_enabled:
            raise ShadowDecisionRuntimeSafetyErrorV1(
                "shadow runtime risk context requires execution_enabled=false"
            )
        for name, expected in (
            ("portfolio", PortfolioRiskContextV1), ("market", MarketRiskContextV1),
            ("position", PositionRiskContextV1),
        ):
            value = getattr(self, name)
            if value is not None and not isinstance(value, expected):
                raise ValueError(f"validated {name} risk context required")
        missing = tuple(sorted(
            {RiskMissingFieldV1(value) for value in self.missing_fields},
            key=lambda value: value.value,
        ))
        object.__setattr__(self, "missing_fields", missing)
        if self.status is RiskContextStatusV1.COMPLETE:
            if any(value is None for value in (
                self.system, self.portfolio, self.market, self.position,
            )) or missing:
                raise ValueError("complete risk contexts require every typed context")
        else:
            if not missing or self.context_id is None or self.available_at_utc is None:
                raise ValueError("incomplete risk context requires provenance and missing fields")
            object.__setattr__(self, "available_at_utc", canonical_utc(
                self.available_at_utc
            ))
            if not self.source_version:
                raise ValueError("incomplete risk context source version required")
        try:
            canonical_digest(self.known_fields)
        except (TypeError, ValueError) as exc:
            raise ValueError("known risk fields must be canonical JSON") from exc


@dataclass(frozen=True)
class ShadowDecisionRuntimeConfigV1:
    repositories: SignalMaterializationRepositoriesV1
    risk_context_provider: Callable[[ShadowDecisionTriggerV1], ShadowDecisionRiskContextsV1]
    fusion_policy: SignalFusionPolicyV1 = SignalFusionPolicyV1()
    decision_policy: DecisionPolicyV1 = DecisionPolicyV1()
    risk_policy: RiskPolicyV1 = RiskPolicyV1()
    runtime_policy: ShadowDecisionRuntimePolicyV1 = ShadowDecisionRuntimePolicyV1()
    capability_surfaces: tuple[object, ...] = ()
    shadow_only: bool = True
    execution_enabled: bool = False
    strict_evidence: bool = False

    def __post_init__(self) -> None:
        if not isinstance(self.repositories, SignalMaterializationRepositoriesV1):
            raise ValueError("validated materialization repositories required")
        if not callable(self.risk_context_provider):
            raise ValueError("risk context provider must be callable")
        if not self.shadow_only or self.execution_enabled:
            raise ShadowDecisionRuntimeSafetyErrorV1(
                "runtime must be shadow_only=true and execution_enabled=false"
            )
        if not isinstance(self.fusion_policy, SignalFusionPolicyV1):
            raise ValueError("validated fusion policy required")
        if not isinstance(self.decision_policy, DecisionPolicyV1):
            raise ValueError("validated decision policy required")
        if not isinstance(self.risk_policy, RiskPolicyV1):
            raise ValueError("validated risk policy required")
        if not isinstance(self.runtime_policy, ShadowDecisionRuntimePolicyV1):
            raise ValueError("validated runtime policy required")

    @property
    def policy_fingerprint(self) -> str:
        return canonical_digest({
            "runtime": self.runtime_policy.policy_digest,
            "materialization_version": SIGNAL_MATERIALIZATION_VERSION_V1,
            "adapter_orchestrator_version": SOURCE_BINDING_VERSION,
            "fusion_policy_version": self.fusion_policy.policy_version,
            "fusion_policy_digest": self.fusion_policy.policy_digest,
            "decision_policy_version": self.decision_policy.policy_version,
            "decision_policy_digest": self.decision_policy.policy_digest,
            "risk_policy_version": self.risk_policy.policy_version,
            "risk_policy_digest": self.risk_policy.policy_digest,
            **({"evidence_provenance_version": EVIDENCE_PROVENANCE_VERSION_V1} if self.strict_evidence else {}),
        })


def decision_evidence_manifest_v1(trigger, materialization) -> dict:
    if trigger.history_cut is None:
        raise ValueError("EVIDENCE_DECISION_CUT_MISSING")
    return {
        "evidence_provenance_version": EVIDENCE_PROVENANCE_VERSION_V1,
        "schema_version": DECISION_EVIDENCE_MANIFEST_SCHEMA_V1,
        "trigger_id": trigger.trigger_id,
        "history_cut": trigger.history_cut,
        "market_snapshot_id": trigger.market_snapshot_id,
        "materialization": materialization.to_dict(semantic=True),
    }


_LATENCY_WINDOW = 1024


class _LatencySeriesV1:
    """Bounded latency series with an exact all-time average.

    ``append`` keeps only the last ``_LATENCY_WINDOW`` values plus a running
    sum/count, so memory and per-cycle cost are constant.  The sum follows the
    same arithmetic as ``sum(list)`` of the interpreter in use (compensated
    summation since CPython 3.12), which keeps ``average`` identical to the
    previous ``round(sum(values) / len(values), 6)``.  ``retain_all`` keeps the
    complete series for the short-lived replay, which reports percentiles.
    """

    __slots__ = ("_window", "_count", "_sum", "_comp", "retain_all", "_all")
    _COMPENSATED = sys.version_info >= (3, 12)

    def __init__(self) -> None:
        self._window: deque[float] = deque(maxlen=_LATENCY_WINDOW)
        self._count = 0
        self._sum = 0.0
        self._comp = 0.0
        self.retain_all = False
        self._all: list[float] = []

    def append(self, value: float) -> None:
        value = float(value)
        self._window.append(value)
        self._count += 1
        if self.retain_all:
            self._all.append(value)
        if not self._COMPENSATED:
            self._sum += value
            return
        total = self._sum + value
        if math.isfinite(total):
            if abs(self._sum) >= abs(value):
                self._comp += (self._sum - total) + value
            else:
                self._comp += (value - total) + self._sum
        self._sum = total

    def __len__(self) -> int:
        return self._count

    @property
    def last(self) -> float:
        return self._window[-1] if self._window else 0.0

    @property
    def average(self) -> float:
        if not self._count:
            return 0.0
        total = self._sum
        if self._COMPENSATED and self._comp and math.isfinite(self._comp):
            total += self._comp
        return total / self._count

    def values(self) -> list[float]:
        """Every value when ``retain_all`` was set before appending, else the window."""
        return list(self._all) if self.retain_all else list(self._window)


class ShadowDecisionHealthMonitorV1:
    def __init__(self, policy: ShadowDecisionRuntimePolicyV1, prior_warnings=()):
        self.policy = policy
        self.history: list[dict[str, Any]] = []
        self.last_emitted = {
            item["code"]: int(item["cycle"]) for item in prior_warnings
        }

    def evaluate(
        self, telemetry: dict[str, Any], *, ledger_valid: bool,
    ) -> tuple[ShadowDecisionHealthWarningCodeV1, ...]:
        self.history.append(telemetry)
        self.history = self.history[-max(3, self.policy.warning_repeat_cycles):]
        codes: set[ShadowDecisionHealthWarningCodeV1] = set()
        if not ledger_valid:
            codes.add(ShadowDecisionHealthWarningCodeV1.LEDGER_VERIFY_FAILED)
        if telemetry["oldest_pending_age_seconds"] >= self.policy.token_starvation_seconds:
            codes.add(ShadowDecisionHealthWarningCodeV1.TOKEN_STARVATION)
        if telemetry["latency_ms"]["end_to_end_last"] >= self.policy.evaluation_latency_warning_ms:
            codes.add(ShadowDecisionHealthWarningCodeV1.EVALUATION_LATENCY_HIGH)
        if telemetry["source_status"]["stale"]:
            codes.add(ShadowDecisionHealthWarningCodeV1.SOURCE_STALENESS_HIGH)
        rows = self.history
        if len(rows) >= self.policy.warning_repeat_cycles:
            pending = [row["pending"] for row in rows]
            committed = [row["evaluations_committed"] for row in rows]
            retries = [row["retries"] for row in rows]
            if pending[-1] and len(set(committed)) == 1:
                codes.add(ShadowDecisionHealthWarningCodeV1.DECISION_NO_PROGRESS)
            if all(new > old for old, new in zip(pending, pending[1:])):
                codes.add(ShadowDecisionHealthWarningCodeV1.DECISION_QUEUE_GROWING)
            if all(new > old for old, new in zip(retries, retries[1:])):
                codes.add(ShadowDecisionHealthWarningCodeV1.DECISION_RETRY_STORM)
        cycle = telemetry["cycle"]
        return tuple(sorted((
            code for code in codes
            if cycle - self.last_emitted.get(code.value, -10**9)
            >= self.policy.warning_cooldown_cycles
        ), key=lambda value: value.value))

    def emitted(self, code: ShadowDecisionHealthWarningCodeV1, cycle: int) -> None:
        self.last_emitted[code.value] = cycle


class ShadowDecisionRuntimeV1:
    execution_enabled = False
    shadow_only = True

    def __init__(
        self, *, root: str | Path, config: ShadowDecisionRuntimeConfigV1,
        allow_test_root: bool = False, now: Callable[[], str] = _utc_now,
        monotonic: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
        trigger_source: Callable[[], Iterable[ShadowDecisionTriggerV1]] | None = None,
        canonical_publication: bool = False,
        code_head: str | None = None,
        sqlite_synchronous: str = "FULL",
        sqlite_journal_mode: str = "WAL",
    ) -> None:
        self.config = config
        self.paths = ShadowDecisionRuntimePathsV1.create(
            root, allow_test_root=allow_test_root,
        )
        self.paths.root.mkdir(parents=True, exist_ok=True)
        self.now = now
        self.monotonic = monotonic
        self.sleep = sleep
        self.trigger_source = trigger_source
        self._force_canonical_publication = bool(canonical_publication)
        self.code_head = code_head or _code_head()
        self.run_id = self.paths.root.name
        self.runtime_status = "RUNNING"
        # Observation only: set by the campaign manager when its cycle profile
        # is on.  Never read by any decision, ledger or replay path.
        self.decision_timing: DecisionTimingRecorderV1 | None = None
        self.last_cycle_profile: dict[str, Any] = {}
        self._latencies: dict[str, _LatencySeriesV1] = {
            name: _LatencySeriesV1() for name in (
                "materialize", "bind", "fusion", "decision", "risk", "ledger",
                "end_to_end",
            )
        }
        self._last_source_status = {"missing": 0, "stale": 0, "invalid": 0}
        self._frontier_status: dict[str, Any] = {
            "lifecycle_state": "UNOBSERVED", "source_generation": None,
            "identity_digest": None, "missing_trigger_ids": (),
            "final_frozen": False,
        }
        self._failure_stage: dict[str, ShadowDecisionFailureCodeV1] = {}
        self._preflight_capabilities()
        self.writer_lock = RuntimeLock(self.paths.writer_lock)
        self.writer_lock.acquire()
        try:
            # Verify exactly once below.  ShadowDecisionLedgerStoreV1 normally
            # verifies on open; doing both made every bounded drain worker scan
            # the complete ledger twice before it could terminalize one batch.
            self.ledger = ShadowDecisionLedgerStoreV1(
                self.paths.ledger_db, verify_on_open=False,
                synchronous=sqlite_synchronous,
                journal_mode=sqlite_journal_mode,
            )
            # Runtimes reopen every cycle: verify what was appended since the
            # persisted VALID anchor (a full pass when there is none).
            verification = self.ledger.verify_appended()
            if verification.status is not ShadowDecisionLedgerVerificationStatusV1.VALID:
                self.ledger.close()
                raise ShadowDecisionRuntimeSafetyErrorV1("ledger preflight verification failed")
            self.state = ShadowDecisionRuntimeStateStoreV1(
                self.paths.state_db, policy_fingerprint=config.policy_fingerprint,
                runtime_policy=config.runtime_policy,
                synchronous=sqlite_synchronous,
                journal_mode=sqlite_journal_mode,
            )
            self._ledger_reconciliation_required = True
            self._reconcile_ledger_state(now_utc=canonical_utc(self.now()))
        except BaseException:
            if hasattr(self, "state"):
                self.state.close()
            if hasattr(self, "ledger"):
                self.ledger.close()
            self.writer_lock.release()
            raise
        self.monitor = ShadowDecisionHealthMonitorV1(
            config.runtime_policy, self.state.warnings(),
        )
        self._persist_process_metadata()

    @property
    def _canonical_publication(self) -> bool:
        return self._force_canonical_publication or callable(
            getattr(self.trigger_source, "publication_frontier", None)
        )

    def _reconcile_ledger_state(self, *, now_utc: str) -> None:
        """Repair the only legal cross-database crash window, fail closed otherwise.

        Entries at or below the persisted reconciled sequence were already
        linked by an earlier reconciliation; only newer entries and prepared
        items need checking.  Duplicate effects are checked over the whole
        ledger in SQL.
        """
        if self.ledger.duplicated_evaluation_id() is not None:
            raise ShadowDecisionRuntimeSafetyErrorV1(
                "multiple ledger effects exist for one evaluation"
            )
        by_evaluation: dict[str, list[Any]] = {}
        for entry in self.ledger.entries_after(self.state.reconciled_ledger_sequence()):
            by_evaluation.setdefault(entry.content.evaluation_id, []).append(entry)
        for item in self.state.ledger_pending_items():
            if item.evaluation_id not in by_evaluation:
                existing = self.ledger.list_by_evaluation_id(item.evaluation_id)
                if existing:
                    by_evaluation[item.evaluation_id] = list(existing)
        for evaluation_id, entries in by_evaluation.items():
            entry = entries[0]
            item = self.state.get_item(evaluation_id)
            if item is None:
                raise ShadowDecisionRuntimeSafetyErrorV1(
                    "ledger effect has no runtime item"
                )
            digest = canonical_digest(entry.content.to_dict())
            if item.state is ShadowDecisionPipelineStateV1.LEDGER_COMMITTED:
                if item.ledger_entry_id != entry.ledger_entry_id:
                    raise ShadowDecisionRuntimeSafetyErrorV1(
                        "committed runtime link contradicts ledger"
                    )
                continue
            self.state.prepare_ledger(
                evaluation_id, ledger_entry_id=entry.ledger_entry_id,
                content=entry.content.to_dict(), content_digest=digest,
                now_utc=now_utc, allow_failed_recovery=True,
            )
            self.state.link_ledger(
                evaluation_id, ledger_entry_id=entry.ledger_entry_id,
                content_digest=digest, now_utc=now_utc,
            )
        for item in self.state.ledger_pending_items():
            entries = by_evaluation.get(item.evaluation_id, [])
            content = ShadowDecisionLedgerContentV1.from_dict(
                self.state.prepared_content(item.evaluation_id)
            )
            digest = canonical_digest(content.to_dict())
            if (
                item.expected_ledger_entry_id != content.ledger_entry_id
                or item.expected_content_digest != digest
            ):
                raise ShadowDecisionRuntimeSafetyErrorV1(
                    "durable ledger prepare payload contradicts metadata"
                )
            if entries:
                entry = entries[0]
                if (
                    entry.ledger_entry_id != content.ledger_entry_id
                    or canonical_digest(entry.content.to_dict()) != digest
                ):
                    raise ShadowDecisionRuntimeSafetyErrorV1(
                        "prepared ledger effect contradicts existing ledger"
                    )
            else:
                attempt_boundary = (
                    self.state.attempt_boundary(item.evaluation_id)
                    if self.config.runtime_policy.verified_dispositions_enabled else None
                )
                entry = self.ledger.append(content, created_at_utc=attempt_boundary or now_utc)
                by_evaluation[item.evaluation_id] = [entry]
            self.state.link_ledger(
                item.evaluation_id, ledger_entry_id=entry.ledger_entry_id,
                content_digest=digest, now_utc=now_utc,
            )
        self.state.set_reconciled_ledger_sequence(self.ledger.entries_total)
        self._ledger_reconciliation_required = False

    def _preflight_capabilities(self) -> None:
        if self.execution_enabled or not self.shadow_only:
            raise ShadowDecisionRuntimeSafetyErrorV1("shadow runtime constants changed")
        assert_runtime_import_surface_safe_v1()
        repository_surfaces = tuple(
            value for value in vars(self.config.repositories).values()
            if value is not None
        )
        assert_no_forbidden_execution_capability_v1(
            self.config.risk_context_provider,
            *((self.trigger_source,) if self.trigger_source is not None else ()),
            *repository_surfaces,
            *self.config.capability_surfaces,
        )
        if self.config.repositories.history is None and all(
            value is None for value in (
                self.config.repositories.event_store,
                self.config.repositories.trade_store,
                self.config.repositories.fused_connection,
            )
        ):
            raise ShadowDecisionRuntimeSafetyErrorV1("no readable durable source store")

    def _persist_process_metadata(self) -> None:
        started = self.now()
        if not self.paths.start.exists():
            _atomic_json(self.paths.start, {
                "schema_version": SHADOW_DECISION_RUNTIME_SCHEMA_V1,
                "run_id": self.run_id, "start_timestamp_utc": canonical_utc(started),
                "code_head": self.code_head,
                "policy_fingerprint": self.config.policy_fingerprint,
                "policy_versions": {
                    "fusion": self.config.fusion_policy.policy_version,
                    "decision": self.config.decision_policy.policy_version,
                    "risk": self.config.risk_policy.policy_version,
                    "runtime": self.config.runtime_policy.policy_version,
                    "materialization": SIGNAL_MATERIALIZATION_VERSION_V1,
                    "adapters": SOURCE_BINDING_VERSION,
                },
                "policy_digests": {
                    "fusion": self.config.fusion_policy.policy_digest,
                    "decision": self.config.decision_policy.policy_digest,
                    "risk": self.config.risk_policy.policy_digest,
                    "runtime": self.config.runtime_policy.policy_digest,
                    "combined_fingerprint": self.config.policy_fingerprint,
                },
                "runtime_policy": self.config.runtime_policy.to_dict(),
                "shadow_only": True, "execution_enabled": False,
            })
        _atomic_json(self.paths.pid, {
            "schema_version": SHADOW_DECISION_RUNTIME_SCHEMA_V1,
            "run_id": self.run_id, "pid": os.getpid(), "started_at_utc": canonical_utc(started),
            "shadow_only": True, "execution_enabled": False,
        })

    def _persist_lifecycle(self, **changes: Any) -> dict[str, Any]:
        """Persist mutable process state without changing the policy snapshot."""
        if self.paths.lifecycle.is_file():
            value = json.loads(self.paths.lifecycle.read_text(encoding="utf-8"))
            if (
                value.get("schema_version")
                != "m3m3-shadow-decision-runtime-lifecycle/v1"
                or value.get("run_id") != self.run_id
            ):
                raise ShadowDecisionRuntimeSafetyErrorV1(
                    "runtime lifecycle identity mismatch"
                )
        else:
            value = {
                "schema_version": "m3m3-shadow-decision-runtime-lifecycle/v1",
                "run_id": self.run_id,
                "shadow_only": True,
                "execution_enabled": False,
                "lifecycle_state": "STARTED",
                "created_at_utc": canonical_utc(self.now()),
            }
        value.update(changes)
        value["updated_at_utc"] = canonical_utc(self.now())
        _atomic_json(self.paths.lifecycle, value)
        return value

    def admit(self, trigger: ShadowDecisionTriggerV1) -> Any:
        if not isinstance(trigger, ShadowDecisionTriggerV1):
            raise ValueError("validated ShadowDecisionTriggerV1 required")
        SignalEvaluationIdentityV1(trigger.chain, trigger.network, trigger.token_address)
        return self.state.admit_trigger(trigger, now_utc=self.now())

    def _crash(self, requested: str | None, point: str) -> None:
        if requested == point:
            raise ShadowDecisionRuntimeCrashV1(point)

    def _parents(self, item) -> tuple[str, ...]:
        explicit = self.state.committed_entries_for_triggers(item.trigger.causal_trigger_ids)
        if len(explicit) != len(set(item.trigger.causal_trigger_ids)):
            raise ShadowDecisionRuntimeErrorV1(
                ShadowDecisionFailureCodeV1.MISSING_SOURCE, transient=True,
            )
        prior = self.ledger.latest_for_token_at_or_before(
            chain=item.trigger.chain, network=item.trigger.network,
            token_address=item.trigger.token_address,
            evaluated_at_utc=item.trigger.evaluated_at_utc,
            exclude_evaluation_id=item.evaluation_id,
        )
        return tuple(sorted(set((
            *explicit, *((prior.ledger_entry_id,) if prior is not None else ()),
        ))))

    @staticmethod
    def _elapsed(started: int) -> float:
        return (time.perf_counter_ns() - started) / 1_000_000.0

    def _process_item(
        self, item, *, now_utc: str, crash_point: str | None,
    ) -> dict[str, str]:
        validity = self.config.runtime_policy.signal_validity_seconds
        if validity is not None and not (
            timedelta(0) <= signal_age_v1(item.trigger, now_utc) <= timedelta(seconds=validity)
        ):
            raise ShadowDecisionRuntimeSafetyErrorV1("signal is outside the evaluation attempt boundary")
        total_started = time.perf_counter_ns()
        self.state.start_attempt(item.evaluation_id, now_utc=now_utc)
        self._failure_stage[item.evaluation_id] = (
            ShadowDecisionFailureCodeV1.MATERIALIZATION_ERROR
        )
        self._crash(crash_point, "BEFORE_MATERIALIZATION")
        identity = SignalEvaluationIdentityV1(
            item.trigger.chain, item.trigger.network, item.trigger.token_address,
        )
        started = time.perf_counter_ns()
        materialization = materialize_signal_sources_v1(
            identity=identity, evaluated_at_utc=item.trigger.evaluated_at_utc,
            repositories=self.config.repositories, **item.trigger.history_selection,
        )
        self._latencies["materialize"].append(self._elapsed(started))
        self._last_source_status = {
            "missing": len(materialization.missing_sources),
            "stale": len(materialization.stale_sources),
            "invalid": len(materialization.invalid_sources),
        }
        self.state.checkpoint(
            item.evaluation_id, state=ShadowDecisionPipelineStateV1.MATERIALIZED,
            now_utc=now_utc,
            materialization_digest=materialization.materialization_digest,
        )
        self._crash(crash_point, "AFTER_MATERIALIZATION")

        self._failure_stage[item.evaluation_id] = ShadowDecisionFailureCodeV1.FUSION_ERROR
        started = time.perf_counter_ns()
        binding = bind_signal_sources_v1(
            identity=identity, evaluated_at_utc=item.trigger.evaluated_at_utc,
            evaluation_id=item.evaluation_id, sources=materialization.sources,
            token_symbol=item.trigger.token_symbol,
        )
        self._latencies["bind"].append(self._elapsed(started))
        started = time.perf_counter_ns()
        fusion = fuse_signals(
            binding.fusion_input, evaluated_at_utc=item.trigger.evaluated_at_utc,
            policy=self.config.fusion_policy,
        )
        self._latencies["fusion"].append(self._elapsed(started))
        self.state.checkpoint(
            item.evaluation_id, state=ShadowDecisionPipelineStateV1.FUSED,
            now_utc=now_utc, materialization_digest=materialization.materialization_digest,
            fusion_digest=fusion.provenance.result_digest,
        )
        self._crash(crash_point, "AFTER_FUSION")

        self._failure_stage[item.evaluation_id] = ShadowDecisionFailureCodeV1.DECISION_ERROR
        started = time.perf_counter_ns()
        decision = decide_fast_v1(
            fusion, evaluated_at_utc=item.trigger.evaluated_at_utc,
            policy=self.config.decision_policy,
        )
        self._latencies["decision"].append(self._elapsed(started))
        self.state.checkpoint(
            item.evaluation_id, state=ShadowDecisionPipelineStateV1.DECIDED,
            now_utc=now_utc, decision_digest=decision.decision_digest,
            decision=decision,
        )
        self._crash(crash_point, "AFTER_DECISION")

        self._failure_stage[item.evaluation_id] = ShadowDecisionFailureCodeV1.RISK_ERROR
        started = time.perf_counter_ns()
        contexts = self.config.risk_context_provider(item.trigger)
        if not isinstance(contexts, ShadowDecisionRiskContextsV1):
            raise ShadowDecisionRuntimeErrorV1(
                ShadowDecisionFailureCodeV1.RISK_ERROR,
            )
        risk_input = RiskGateInputV1(
            decision, item.trigger.evaluated_at_utc, contexts.system,
            contexts.portfolio, contexts.market, contexts.position,
            self.config.risk_policy.policy_version,
            context_status=contexts.status,
            missing_fields=contexts.missing_fields,
            context_id=contexts.context_id,
            context_available_at_utc=contexts.available_at_utc,
            context_source_version=contexts.source_version,
            known_fields=contexts.known_fields,
        )
        risk = decide_risk_v1(risk_input, policy=self.config.risk_policy)
        self._latencies["risk"].append(self._elapsed(started))
        self.state.checkpoint(
            item.evaluation_id, state=ShadowDecisionPipelineStateV1.RISK_EVALUATED,
            now_utc=now_utc, risk_digest=risk.risk_decision_digest,
        )
        self._crash(crash_point, "AFTER_RISK_EVALUATION")

        content = build_shadow_decision_ledger_content_v1(
            materialization=materialization, fusion_input=binding.fusion_input,
            fusion_result=fusion, decision=decision, risk_input=risk_input,
            risk_decision=risk, risk_policy_digest=self.config.risk_policy.policy_digest,
            causal_parent_ids=self._parents(item),
            evidence_manifest=decision_evidence_manifest_v1(item.trigger, materialization)
            if self.config.strict_evidence else None,
        )
        self._failure_stage[item.evaluation_id] = ShadowDecisionFailureCodeV1.LEDGER_ERROR
        content_digest = canonical_digest(content.to_dict())
        self.state.prepare_ledger(
            item.evaluation_id, ledger_entry_id=content.ledger_entry_id,
            content=content.to_dict(), content_digest=content_digest,
            now_utc=now_utc,
        )
        # From durable prepare until the runtime link commits there is one
        # legal cross-database crash window.  Reconcile the next cycle only if
        # execution actually passed through that window; steady-state cycles
        # must not rescan the complete ledger.
        self._ledger_reconciliation_required = True
        self._crash(crash_point, "AFTER_LEDGER_PREPARE")
        started = time.perf_counter_ns()
        entry = self.ledger.append(content, created_at_utc=now_utc)
        self._latencies["ledger"].append(self._elapsed(started))
        self._crash(crash_point, "AFTER_LEDGER_APPEND")
        self._crash(crash_point, "BEFORE_MARK_COMMITTED")
        self.state.link_ledger(
            item.evaluation_id, ledger_entry_id=entry.ledger_entry_id,
            content_digest=content_digest, now_utc=now_utc,
            _failpoint=(
                "AFTER_LINK_BEFORE_COMMIT"
                if crash_point == "AFTER_LINK_BEFORE_COMMIT" else None
            ),
        )
        self._ledger_reconciliation_required = False
        self._failure_stage.pop(item.evaluation_id, None)
        self._observe_decision_timing(item, materialization, entry)
        self._latencies["end_to_end"].append(self._elapsed(total_started))
        return {
            "evaluation_id": item.evaluation_id,
            "trigger_id": item.trigger.trigger_id,
            "ledger_entry_id": entry.ledger_entry_id,
        }

    def _observe_decision_timing(self, item, materialization, entry) -> None:
        """Record per-decision latencies after the ledger link committed.

        Telemetry only: nothing is added to ledger content.  Any failure is
        swallowed (the decision is already durable and must not be failed).
        """
        recorder = self.decision_timing
        if recorder is None:
            return
        try:
            sources = materialization.sources
            observed = [
                getattr(getattr(sources, name, None), "observed_at_utc", None)
                for name in vars(sources)
            ]
            recorder.record_decision(
                parse=parse_utc,
                evaluated_at_utc=item.trigger.evaluated_at_utc,
                first_seen_at_utc=item.created_at_utc,
                ledger_created_at_utc=entry.created_at_utc,
                # Wall clock, not the injected self.now: observation must not consume
                # clock ticks of a stepping/fake clock.
                committed_at_utc=canonical_utc(_utc_now()),
                evidence_observed_at_utc=observed,
            )
        except Exception:  # noqa: BLE001
            recorder.errors += 1

    @staticmethod
    def _failure_for_stage(stage: str) -> ShadowDecisionFailureCodeV1:
        return {
            "MATERIALIZATION": ShadowDecisionFailureCodeV1.MATERIALIZATION_ERROR,
            "FUSION": ShadowDecisionFailureCodeV1.FUSION_ERROR,
            "DECISION": ShadowDecisionFailureCodeV1.DECISION_ERROR,
            "RISK": ShadowDecisionFailureCodeV1.RISK_ERROR,
            "LEDGER": ShadowDecisionFailureCodeV1.LEDGER_ERROR,
        }.get(stage, ShadowDecisionFailureCodeV1.INTERNAL_INVARIANT)

    def _handle_failure(self, item, error: BaseException, *, now_utc: str) -> None:
        current = self.state.get_item(item.evaluation_id)
        if current is not None and current.state is ShadowDecisionPipelineStateV1.LEDGER_PENDING:
            self._failure_stage.pop(item.evaluation_id, None)
            if isinstance(error, ShadowDecisionLedgerContradictionV1):
                if self.config.runtime_policy.max_runtime_queued_triggers is not None:
                    raise ShadowDecisionRuntimeSafetyErrorV1("prepared ledger contradicts the ledger") from error
                self.state.fail(
                    item.evaluation_id,
                    code=ShadowDecisionFailureCodeV1.LEDGER_CONTRADICTION,
                    now_utc=now_utc,
                )
                self._emit_warning(
                    ShadowDecisionHealthWarningCodeV1.LEDGER_CONTRADICTION,
                    cycle=self.state.current_cycle() + 1, now_utc=now_utc,
                    context={"evaluation_id": item.evaluation_id},
                )
                return
            # The durable prepare is the recovery point.  A restart or the next
            # cycle will append/link idempotently; it must never become FAILED.
            return
        attempts = current.attempt_count
        if isinstance(error, ShadowDecisionLedgerContradictionV1):
            code, transient = ShadowDecisionFailureCodeV1.LEDGER_CONTRADICTION, False
        elif isinstance(error, ShadowDecisionRuntimeErrorV1):
            code, transient = error.code, error.transient
        elif isinstance(error, ShadowDecisionRuntimeStateErrorV1):
            code, transient = ShadowDecisionFailureCodeV1.INTERNAL_INVARIANT, False
        elif isinstance(error, ValueError):
            text = str(error).lower()
            code = (
                ShadowDecisionFailureCodeV1.IDENTITY_MISMATCH
                if "identity" in text else self._failure_stage.get(
                    item.evaluation_id,
                    ShadowDecisionFailureCodeV1.INTERNAL_INVARIANT,
                )
            )
            transient = False
        else:
            code, transient = self._failure_stage.get(
                item.evaluation_id,
                ShadowDecisionFailureCodeV1.INTERNAL_INVARIANT,
            ), False
        self._failure_stage.pop(item.evaluation_id, None)
        if transient and attempts <= self.config.runtime_policy.max_retries:
            retry_at = (
                datetime.fromisoformat(now_utc.replace("Z", "+00:00"))
                + timedelta(seconds=(
                    self.config.runtime_policy.retry_backoff_seconds * attempts
                ))
            ).isoformat(timespec="microseconds").replace("+00:00", "Z")
            self.state.defer(
                item.evaluation_id, code=code, next_retry_at_utc=retry_at,
                now_utc=now_utc,
            )
        else:
            self.state.fail(item.evaluation_id, code=code, now_utc=now_utc)
        if code is ShadowDecisionFailureCodeV1.LEDGER_CONTRADICTION:
            self._emit_warning(
                ShadowDecisionHealthWarningCodeV1.LEDGER_CONTRADICTION,
                cycle=self.state.current_cycle() + 1, now_utc=now_utc,
                context={"evaluation_id": item.evaluation_id},
            )

    def _emit_warning(
        self, code: ShadowDecisionHealthWarningCodeV1, *, cycle: int,
        now_utc: str, context: dict[str, Any],
    ) -> None:
        warning_id = canonical_digest({
            "schema_version": WARNING_SCHEMA_V1, "cycle": cycle,
            "code": code.value, "context": context,
        })
        payload = {
            "schema_version": WARNING_SCHEMA_V1, "warning_id": warning_id,
            "cycle": cycle, "recorded_at_utc": now_utc,
            "code": code.value, "context": context,
        }
        self.state.append_warning(
            warning_id=warning_id, cycle=cycle, recorded_at_utc=now_utc,
            code=code, context=context,
        )
        _append_jsonl(self.paths.warnings, payload)
        self.monitor.emitted(code, cycle)

    def _latency_summary(self) -> dict[str, float]:
        result: dict[str, float] = {}
        for name, series in self._latencies.items():
            result[f"{name}_last"] = 0.0 if not len(series) else round(series.last, 6)
            result[f"{name}_average"] = 0.0 if not len(series) else round(
                series.average, 6,
            )
        return result

    def _record_telemetry(self, *, cycle: int, now_utc: str) -> dict[str, Any]:
        # Per-token maps grow with the run (MBs per line); the per-cycle payload
        # carries bounded summaries.  Full maps stay in report/close paths.
        stats = self.state.stats(now_utc=now_utc, token_maps=False)
        tokens = self.state.token_queue_summary(
            per_token_limit=self.config.runtime_policy.max_pending_per_token,
        )
        ledger_metrics = self.ledger.metrics()
        process = psutil.Process()
        waiting = stats["admission"].get("WAITING", 0)
        admitted = stats["admission"].get("ADMITTED", 0)
        global_pressure = (
            "PAUSED" if waiting and admitted >= self.config.runtime_policy.max_pending_global
            else "THROTTLED" if waiting else "NORMAL"
        )
        payload = {
            "schema_version": TELEMETRY_SCHEMA_V1, "cycle": cycle,
            "timestamp_utc": now_utc, "runtime_status": self.runtime_status,
            "shadow_only": True, "execution_enabled": False,
            **stats,
            "evaluations_admitted": stats["admission"].get("ADMITTED", 0),
            "evaluations_committed": stats["states"].get("LEDGER_COMMITTED", 0),
            **({"evaluations_expired": stats["states"].get("EXPIRED", 0)}
               if self.config.runtime_policy.signal_validity_seconds is not None else {}),
            "latency_ms": self._latency_summary(),
            "source_status": dict(self._last_source_status),
            "publication_frontier": dict(self._frontier_status),
            "decisions": {
                "ENTER": ledger_metrics["enters"], "WATCH": ledger_metrics["watches"],
                "REJECT": ledger_metrics["rejects"], "ALLOW": ledger_metrics["allows"],
                "DEFER": ledger_metrics["defers"], "BLOCK": ledger_metrics["blocks"],
            },
            "queue_pressure": {
                "global_limit": self.config.runtime_policy.max_pending_global,
                "per_token_limit": self.config.runtime_policy.max_pending_per_token,
                "waiting": waiting, "state": global_pressure,
                **({
                    "max_runtime_queued_triggers": self.config.runtime_policy.max_runtime_queued_triggers,
                    "accepted": stats["evaluations_total"],
                    "admitted": admitted,
                    "queued": stats["pending"],
                    "not_admitted_load": stats["states"].get("NOT_ADMITTED_LOAD", 0),
                } if self.config.runtime_policy.max_runtime_queued_triggers is not None else {}),
                "per_token_summary": tokens,
            },
            "rss_bytes": process.memory_info().rss,
        }
        if self.decision_timing is not None:
            payload["decision_timing"] = self.decision_timing.drain()
        self.state.append_telemetry(
            cycle=cycle, recorded_at_utc=now_utc, payload=payload,
        )
        _append_jsonl(self.paths.telemetry, payload)
        verification = self.ledger.verify_appended()
        for code in self.monitor.evaluate(
            payload,
            ledger_valid=(
                verification.status is ShadowDecisionLedgerVerificationStatusV1.VALID
            ),
        ):
            self._emit_warning(code, cycle=cycle, now_utc=now_utc, context={})
        return payload

    def process_cycle(
        self, *, now_utc: str | None = None, crash_point: str | None = None,
        record_telemetry: bool = True, drain_all: bool = False,
        ingest_source: bool = True, canonical_drain: bool = False,
        batch_admission_refill: bool = False,
        should_yield: Callable[[], bool] | None = None,
    ) -> dict[str, Any]:
        self.state.invalidate_waiting_view()
        now = canonical_utc(now_utc or self.now())
        lap = StageLapV1()
        if self._ledger_reconciliation_required:
            self._reconcile_ledger_state(now_utc=now)
        validity = self.config.runtime_policy.signal_validity_seconds
        if validity is not None:
            effective = self.state.signal_pass_boundary(now)
            if effective is None:
                return {"clock_behind": True, **self.state.compact_stats(now_utc=now)}
            now = effective

        def yielded() -> dict[str, Any]:
            if validity is not None:
                self.state.retain_signal_pass(now)
            return {"deadline_reached": True}

        lap.mark("reconcile")
        if ingest_source and self.trigger_source is not None:
            joint_reader = getattr(self.trigger_source, "read_consistent_snapshot", None)
            if callable(joint_reader):
                if isinstance(self.trigger_source, _JsonlTriggerSourceV1):
                    source_snapshot = joint_reader(
                        should_yield=should_yield,
                        durable_admission_order=self.config.runtime_policy.max_runtime_queued_triggers is not None,
                    )
                    if source_snapshot is None:
                        return yielded()
                else:
                    source_snapshot = joint_reader()
                visible_triggers = tuple(source_snapshot.triggers)
                frontier = source_snapshot.frontier
            else:
                visible_triggers = tuple(self.trigger_source())
                frontier_provider = getattr(
                    self.trigger_source, "publication_frontier", None,
                )
                frontier = frontier_provider() if callable(frontier_provider) else None
            # Admission is idempotent; re-admitting every known trigger cost one
            # transaction per trigger per cycle, linear in run length.
            lap.mark("read_source")
            known = self.state.known_trigger_ids()
            for trigger in visible_triggers:
                if should_yield is not None and should_yield():
                    return yielded()
                if trigger.trigger_id not in known:
                    self.admit(trigger)
            lap.mark("admit_new")
            if frontier is not None:
                source_by_id = {
                    trigger.trigger_id: trigger for trigger in visible_triggers
                }
                readiness = self.state.validate_frontier_readiness(
                    source_generation=int(frontier["generation"]),
                    trigger_ids=tuple(frontier["trigger_ids"]),
                    durable_trigger_count=int(frontier["durable_trigger_count"]),
                    identity_digest=str(frontier["identity_digest"]),
                    max_evaluated_at_utc=frontier.get("max_evaluated_at_utc"),
                    max_durable_order=frontier.get("max_durable_order"),
                    max_trigger_kind=frontier.get("max_trigger_kind"),
                    max_trigger_id=frontier.get("max_trigger_id"),
                    producer_closed_at_utc=str(frontier["producer_closed_at_utc"]),
                    source_triggers=source_by_id, observed_at_utc=now,
                    final_frozen=bool(frontier.get("final_frozen", False)),
                    should_yield=should_yield,
                )
                if readiness is None:
                    return yielded()
                self._frontier_status = {
                    "lifecycle_state": (
                        "READY" if readiness.ready
                        else "WAITING_FOR_FRONTIER_MEMBERS"
                    ),
                    "source_generation": readiness.source_generation,
                    "identity_digest": readiness.identity_digest,
                    "missing_trigger_ids": readiness.missing_trigger_ids,
                    "final_frozen": readiness.final_frozen,
                }
                if readiness.ready:
                    closed = self.state.close_ready_publication_frontier(
                        readiness, observed_at_utc=now, should_yield=should_yield,
                    )
                    if closed is None:
                        return yielded()
                    self._frontier_status["lifecycle_state"] = "CLOSED"
            lap.mark("frontier")
        if should_yield is not None and should_yield():
            return yielded()
        admission_rebalance = (
            self.state.rebalance_canonical_drain_admission(now_utc=now)
            if canonical_drain else None
        )
        self.state.admit_waiting(now_utc=now)
        lap.mark("admit_waiting")
        pending_before = self.state.pending_count()
        attempted = 0
        expired = 0
        limit = self.config.runtime_policy.max_evaluations_per_cycle
        last_committed: dict[str, str] | None = None
        while True:
            if should_yield is not None and should_yield():
                return yielded()
            if validity is not None:
                items = self.state.signal_work_items(
                    now_utc=now, limit=limit - attempted - expired,
                    canonical=self._canonical_publication,
                )
            else:
                select_items = self.state.closed_ready_items if self._canonical_publication else self.state.ready_items
                items = select_items(now_utc=now, limit=limit)
            # Fair admission can fill every slot with items behind an older
            # WAITING head; canonical publication would then stall for the rest
            # of the run.  Reassign the existing slots once per cycle.
            if (
                not items and self._canonical_publication
                and admission_rebalance is None
                and self.state.canonical_prefix_waits_for_admission()
            ):
                admission_rebalance = self.state.rebalance_canonical_drain_admission(
                    now_utc=now,
                )
                continue
            for item in items:
                if should_yield is not None and should_yield():
                    return yielded()
                if validity is not None and signal_age_v1(item.trigger, now) > timedelta(seconds=validity):
                    if self.ledger.list_by_evaluation_id(item.evaluation_id):
                        raise ShadowDecisionRuntimeSafetyErrorV1("pending expiration contradicts a ledger effect")
                    self.state.expire_item(item, now_utc=now)
                    expired += 1
                else:
                    attempted += 1
                    try:
                        last_committed = self._process_item(
                            item, now_utc=now, crash_point=crash_point,
                        )
                    except ShadowDecisionRuntimeCrashV1:
                        raise
                    except BaseException as error:
                        self._handle_failure(item, error, now_utc=now)
                        if self.config.runtime_policy.verified_dispositions_enabled and self._canonical_publication:
                            # This head is still unresolved. Re-select from the
                            # durable prefix on the next cycle.
                            drain_all = False
                            break
                if not batch_admission_refill:
                    self.state.admit_waiting(now_utc=now)
            # The selected batch is immutable for this loop iteration.  Replay
            # can therefore refill the same bounded admission slots once after
            # the batch instead of rescanning the complete WAITING population
            # after every item.  Normal runtime scheduling remains unchanged.
            if batch_admission_refill and items:
                self.state.admit_waiting(now_utc=now)
            if not drain_all or not items or (validity is not None and attempted + expired >= limit):
                break
        if should_yield is not None and should_yield():
            return yielded()
        # Every append is prepared first, so with nothing LEDGER_PENDING the
        # whole ledger is linked and the next open need not re-read it.
        if not self.state.ledger_pending_items():
            self.state.set_reconciled_ledger_sequence(self.ledger.entries_total)
        lap.mark("evaluate")
        if validity is not None:
            self.state.retain_signal_pass(None)
        cycle = self.state.next_cycle()
        if record_telemetry:
            lap.mark("next_cycle")
            payload = self._record_telemetry(cycle=cycle, now_utc=now)
            lap.mark("telemetry")
            self.last_cycle_profile = {
                "stages": lap.snapshot(), "total_s": round(lap.total(), 6),
                "attempted": attempted,
            }
            return payload
        # Replay/final drains persist compact, dedicated progress records.
        # Avoid rebuilding full per-token telemetry on every bounded batch.
        compact = self.state.compact_stats(
            now_utc=now, last_committed=last_committed,
        )
        return {
            "schema_version": "m3m3-shadow-decision-runtime-compact-cycle/v1",
            "cycle": cycle,
            "timestamp_utc": now,
            "runtime_status": self.runtime_status,
            "canonical_drain_admission": admission_rebalance,
            "blocking_before": pending_before,
            "attempted": attempted,
            **({"expired_this_cycle": expired} if validity is not None else {}),
            "terminalized": max(0, pending_before - int(compact["pending"])),
            **compact,
        }

    def run(
        self, *, duration_seconds: float | None = None,
        max_cycles: int | None = None, cycle_interval_seconds: float = 1.0,
        final_frontier_path: str | Path | None = None,
        orchestrated_stop_file: str | Path | None = None,
        drain_timeout_seconds: float = 300.0,
    ) -> dict[str, Any]:
        if duration_seconds is None and max_cycles is None:
            raise ValueError("bounded runtime requires duration or max_cycles")
        if duration_seconds is not None and (
            not math.isfinite(duration_seconds) or duration_seconds <= 0
        ):
            raise ValueError("duration must be finite and positive")
        if max_cycles is not None and (type(max_cycles) is not int or max_cycles < 1):
            raise ValueError("max_cycles must be positive")
        if not math.isfinite(cycle_interval_seconds) or cycle_interval_seconds < 0:
            raise ValueError("cycle interval must be finite and nonnegative")
        orchestrated = (
            final_frontier_path is not None or orchestrated_stop_file is not None
        )
        if orchestrated and (
            final_frontier_path is None or orchestrated_stop_file is None
        ):
            raise ValueError("orchestrated runtime requires frontier and stop file")
        if orchestrated and (
            not math.isfinite(drain_timeout_seconds) or drain_timeout_seconds <= 0
        ):
            raise ValueError("orchestrated drain timeout must be finite and positive")
        frontier_path = (
            None if final_frontier_path is None else Path(final_frontier_path).resolve()
        )
        stop_file = (
            None if orchestrated_stop_file is None
            else Path(orchestrated_stop_file).resolve()
        )
        drain_status_path = self.paths.root / "reports" / "drain-status.json"
        started = self.monotonic()
        start_metadata = json.loads(self.paths.start.read_text(encoding="utf-8"))
        if self.paths.lifecycle.is_file():
            lifecycle = json.loads(self.paths.lifecycle.read_text(encoding="utf-8"))
            if (
                lifecycle.get("schema_version")
                != "m3m3-shadow-decision-runtime-lifecycle/v1"
                or lifecycle.get("run_id") != self.run_id
            ):
                raise ShadowDecisionRuntimeSafetyErrorV1(
                    "runtime lifecycle identity mismatch"
                )
        else:
            wall_started = datetime.fromisoformat(
                self.now().replace("Z", "+00:00")
            )
            initial_lifecycle = {
                "planned_duration_seconds": duration_seconds,
                "max_cycles": max_cycles,
                "cycle_interval_seconds": cycle_interval_seconds,
                "orchestrated_final_drain": orchestrated,
                "final_frontier_path": (
                    None if frontier_path is None else str(frontier_path)
                ),
                "orchestrated_stop_file": (
                    None if stop_file is None else str(stop_file)
                ),
                "drain_timeout_seconds": (
                    drain_timeout_seconds if orchestrated else None
                ),
                "deadline_utc": None if duration_seconds is None else (
                    wall_started + timedelta(seconds=duration_seconds)
                ).isoformat(timespec="microseconds").replace("+00:00", "Z"),
                "lifecycle_state": "RUNNING",
                "stop_requested": False,
            }
            # One-way compatibility for roots created before lifecycle.json.
            # The legacy snapshot is read but is never rewritten.
            for name in (
                "planned_duration_seconds", "max_cycles",
                "cycle_interval_seconds", "orchestrated_final_drain",
                "final_frontier_path", "orchestrated_stop_file",
                "drain_timeout_seconds", "deadline_utc",
                "drain_started_at_utc", "drain_deadline_utc",
            ):
                if name in start_metadata:
                    initial_lifecycle[name] = start_metadata[name]
            if start_metadata.get("drain_started_at_utc"):
                initial_lifecycle["lifecycle_state"] = "DRAINING"
            lifecycle = self._persist_lifecycle(**initial_lifecycle)
        duration_budget = duration_seconds
        if orchestrated and duration_seconds is not None and lifecycle.get(
            "deadline_utc"
        ):
            duration_budget = max(0.0, min(
                duration_seconds,
                (parse_utc(lifecycle["deadline_utc"]) - parse_utc(
                    self.now()
                )).total_seconds(),
            ))
        cycles = 0
        last: dict[str, Any] = {}
        drain_started: float | None = None
        drain_timeout_budget = drain_timeout_seconds
        if orchestrated and lifecycle.get("drain_started_at_utc"):
            self.runtime_status = "DRAINING"
            drain_started = self.monotonic()
            drain_timeout_budget = max(0.0, (
                parse_utc(lifecycle["drain_deadline_utc"])
                - parse_utc(self.now())
            ).total_seconds())
        stop_reason = "DURATION_REACHED" if duration_seconds is not None else "MAX_CYCLES_REACHED"
        try:
            while True:
                duration_reached = (
                    duration_budget is not None
                    and self.monotonic() - started >= duration_budget
                )
                cycles_reached = max_cycles is not None and cycles >= max_cycles
                boundary_reached = duration_reached or cycles_reached
                if boundary_reached and not orchestrated:
                    break
                if boundary_reached and drain_started is None:
                    drain_started = self.monotonic()
                    self.runtime_status = "DRAINING"
                    drain_started_at = canonical_utc(self.now())
                    drain_deadline = (
                        parse_utc(drain_started_at)
                        + timedelta(seconds=drain_timeout_seconds)
                    ).isoformat(timespec="microseconds").replace("+00:00", "Z")
                    lifecycle = self._persist_lifecycle(**{
                        "lifecycle_state": "DRAINING",
                        "drain_started_at_utc": drain_started_at,
                        "drain_deadline_utc": drain_deadline,
                    })

                last = self.process_cycle()
                cycles += 1
                if drain_started is not None:
                    assert frontier_path is not None and stop_file is not None
                    drain = self._orchestrated_drain_status(frontier_path)
                    _atomic_json(drain_status_path, drain)
                    if stop_file.exists() and drain["converged"]:
                        stop_reason = "FRONTIER_DRAINED"
                        lifecycle = self._persist_lifecycle(
                            lifecycle_state="STOPPING",
                            stop_requested=True,
                            stop_requested_at_utc=canonical_utc(self.now()),
                            stop_reason=stop_reason,
                        )
                        break
                    if self.monotonic() - drain_started >= drain_timeout_budget:
                        self.runtime_status = "FINALIZATION_FAILED"
                        failed = {
                            "schema_version": SHADOW_DECISION_RUNTIME_SCHEMA_V1,
                            "run_id": self.run_id,
                            "cycles_this_session": cycles,
                            "finished_at_utc": canonical_utc(self.now()),
                            "shadow_only": True, "execution_enabled": False,
                            "runtime_status": self.runtime_status,
                            "stop_reason": "DRAIN_TIMEOUT",
                            "drain": drain,
                            "state": self.state.stats(now_utc=self.now()),
                            "ledger": self.ledger.metrics(),
                            "clean_shutdown": False,
                        }
                        _atomic_json(self.paths.final_report, failed)
                        lifecycle = self._persist_lifecycle(
                            lifecycle_state="FINALIZATION_FAILED",
                            stop_reason="DRAIN_TIMEOUT",
                            shutdown_state="FAILED",
                        )
                        raise ShadowDecisionRuntimeSafetyErrorV1(
                            "orchestrated final frontier drain timed out"
                        )
                if cycle_interval_seconds:
                    self.sleep(cycle_interval_seconds)
        except BaseException as error:
            if self.runtime_status != "FINALIZATION_FAILED":
                self.runtime_status = "FAILED"
                lifecycle = self._persist_lifecycle(
                    lifecycle_state="FAILED",
                    shutdown_state="FAILED",
                    error_type=type(error).__name__,
                    error=str(error),
                )
            raise
        self.runtime_status = "STOPPED"
        lifecycle = self._persist_lifecycle(
            lifecycle_state="STOPPED",
            shutdown_state="CLEAN",
            stop_reason=stop_reason,
            stopped_at_utc=canonical_utc(self.now()),
        )
        report = {
            "schema_version": SHADOW_DECISION_RUNTIME_SCHEMA_V1,
            "run_id": self.run_id, "cycles_this_session": cycles,
            "finished_at_utc": canonical_utc(self.now()),
            "shadow_only": True, "execution_enabled": False,
            "runtime_status": self.runtime_status,
            "stop_reason": stop_reason,
            "state": self.state.stats(now_utc=self.now()),
            "ledger": self.ledger.metrics(),
            "clean_shutdown": True,
        }
        _atomic_json(self.paths.final_report, report)
        return report if orchestrated else (last or report)

    def _orchestrated_drain_status(self, frontier_path: Path) -> dict[str, Any]:
        if not frontier_path.is_file():
            return {
                "schema_version": "m3m3-shadow-decision-runtime-drain/v1",
                "run_id": self.run_id, "runtime_status": "DRAINING",
                "frontier_frozen": False, "converged": False,
                "reasons": ["FRONTIER_NOT_FROZEN"],
                "shadow_only": True, "execution_enabled": False,
            }
        frontier = read_final_trigger_frontier_v1(frontier_path)
        triggers = self.state.all_triggers()
        trigger_ids = tuple(sorted(trigger.trigger_id for trigger in triggers))
        identity_digest = canonical_digest({"identities": trigger_ids})
        expected_ids = set(frontier.trigger_ids)
        missing_frontier_members = tuple(sorted(expected_ids.difference(trigger_ids)))
        unexpected_frontier_members = tuple(sorted(set(trigger_ids).difference(expected_ids)))
        local_frontier = self.state.publication_frontier()
        exact_final_members = (
            len(trigger_ids) == frontier.durable_trigger_count
            and identity_digest == frontier.identity_digest
            and (not frontier.trigger_ids or set(trigger_ids) == expected_ids)
        )
        local_frontier_matches = (
            local_frontier is not None
            and int(local_frontier["durable_trigger_count"])
                == frontier.durable_trigger_count
            and str(local_frontier["identity_digest"]) == frontier.identity_digest
            and (
                not frontier.trigger_ids
                or set(local_frontier["trigger_ids"]) == expected_ids
            )
        )
        if exact_final_members and not local_frontier_matches:
            source_by_id = {trigger.trigger_id: trigger for trigger in triggers}
            derived_max = max((
                (
                    trigger.evaluated_at_utc, trigger.durable_order,
                    trigger.trigger_kind.value, trigger.trigger_id,
                ) for trigger in triggers
            ), default=None)
            readiness = self.state.validate_frontier_readiness(
                source_generation=(
                    1 if local_frontier is None
                    else int(local_frontier["generation"]) + 1
                ),
                trigger_ids=trigger_ids,
                durable_trigger_count=frontier.durable_trigger_count,
                identity_digest=frontier.identity_digest,
                max_evaluated_at_utc=(
                    None if derived_max is None else derived_max[0]
                ),
                max_durable_order=None if derived_max is None else derived_max[1],
                max_trigger_kind=None if derived_max is None else derived_max[2],
                max_trigger_id=None if derived_max is None else derived_max[3],
                producer_closed_at_utc=frontier.producer_closed_at_utc,
                source_triggers=source_by_id, observed_at_utc=self.now(),
                final_frozen=True,
            )
            local_frontier = self.state.close_ready_publication_frontier(
                readiness, observed_at_utc=self.now(),
            )
            local_frontier_matches = True
        stats = self.state.stats(now_utc=self.now())
        ledger_entries = self.ledger.entries()
        ledger_count = len(ledger_entries)
        items = self.state.all_items()
        failed = sum(
            item.state is ShadowDecisionPipelineStateV1.FAILED for item in items
        )
        ledger_pending = sum(
            item.state is ShadowDecisionPipelineStateV1.LEDGER_PENDING
            for item in items
        )
        broken_links = sum(
            item.state is ShadowDecisionPipelineStateV1.LEDGER_COMMITTED
            and item.ledger_entry_id is None for item in items
        )
        runtime_links = {
            item.evaluation_id: item.ledger_entry_id for item in items
            if item.state is ShadowDecisionPipelineStateV1.LEDGER_COMMITTED
            and item.ledger_entry_id is not None
        }
        ledger_links = {
            entry.content.evaluation_id: entry.ledger_entry_id
            for entry in ledger_entries
        }
        link_mismatches = tuple(sorted(
            evaluation_id for evaluation_id in set(runtime_links) | set(ledger_links)
            if runtime_links.get(evaluation_id) != ledger_links.get(evaluation_id)
        ))
        verification = self.ledger.verify()
        reasons: list[str] = []
        if frontier.run_id != self.run_id:
            reasons.append("RUN_ID_MISMATCH")
        if frontier.frontier_state != "FINAL_FROZEN":
            reasons.append("FRONTIER_NOT_FINAL_FROZEN")
        if len(trigger_ids) != frontier.durable_trigger_count:
            reasons.append("TRIGGER_COUNT_MISMATCH")
        if identity_digest != frontier.identity_digest:
            reasons.append("TRIGGER_IDENTITY_MISMATCH")
        if frontier.trigger_ids and missing_frontier_members:
            reasons.append("MISSING_FRONTIER_MEMBERS")
        if frontier.trigger_ids and unexpected_frontier_members:
            reasons.append("UNEXPECTED_FRONTIER_MEMBERS")
        if not local_frontier_matches:
            reasons.append("FINAL_FRONTIER_NOT_CLOSED")
        else:
            self.state.mark_frontier_final_frozen(
                source_generation=int(local_frontier["generation"]),
                identity_digest=frontier.identity_digest,
                durable_trigger_count=frontier.durable_trigger_count,
                missing_trigger_ids=(), observed_at_utc=self.now(),
            )
        if stats["pending"]:
            reasons.append("RUNTIME_PENDING")
        if failed:
            reasons.append("RUNTIME_FAILED")
        if ledger_pending:
            reasons.append("LEDGER_PENDING")
        if broken_links:
            reasons.append("BROKEN_LEDGER_LINK")
        if link_mismatches:
            reasons.append("LEDGER_IDENTITY_MISMATCH")
        expired = stats["states"].get("EXPIRED", 0)
        load_rejected = stats["states"].get("NOT_ADMITTED_LOAD", 0)
        if ledger_count + expired + load_rejected != frontier.durable_trigger_count:
            reasons.append("LEDGER_COUNT_MISMATCH")
        if self.config.runtime_policy.verified_dispositions_enabled and not reasons:
            _signal_source_dispositions(self, canonical=True, sealed=True)
        if verification.status is not ShadowDecisionLedgerVerificationStatusV1.VALID:
            reasons.append("LEDGER_INVALID")
        return {
            "schema_version": "m3m3-shadow-decision-runtime-drain/v1",
            "run_id": self.run_id, "runtime_status": "DRAINING",
            "frontier_frozen": True,
            "frontier_identity_digest": frontier.identity_digest,
            "runtime_trigger_identity_digest": identity_digest,
            "missing_frontier_member_ids": list(missing_frontier_members),
            "unexpected_frontier_member_ids": list(unexpected_frontier_members),
            "local_frontier_closed": "FINAL_FRONTIER_NOT_CLOSED" not in reasons,
            "durable_trigger_count": frontier.durable_trigger_count,
            "runtime_consumed_count": len(trigger_ids),
            "ledger_entry_count": ledger_count,
            **({"expired": expired} if self.config.runtime_policy.signal_validity_seconds is not None else {}),
            "pending": stats["pending"],
            **({"runtime_queue": stats["runtime_queue"]} if "runtime_queue" in stats else {}),
            "failed": failed, "ledger_pending": ledger_pending,
            "broken_links": broken_links,
            "link_mismatches": list(link_mismatches),
            "ledger_verification": verification.status.value,
            "oldest_unconsumed": (
                None if (
                    identity_digest == frontier.identity_digest
                    and not stats["pending"] and not failed and not ledger_pending
                    and not broken_links and not link_mismatches
                ) else "PRESENT"
            ),
            "converged": not reasons, "reasons": reasons,
            "shadow_only": True, "execution_enabled": False,
        }

    def close(self, *, clean: bool = False) -> None:
        """Close the runtime; ``clean`` records the state store's clean-close marker.

        Callers pass ``clean=True`` only on a normal shutdown (no exception in
        flight).  Default and every error path keep the plain close.
        """
        if clean:
            self.state.close_clean()
        else:
            self.state.close()
        self.ledger.close()
        self.writer_lock.release()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close(clean=exc_type is None)


@dataclass(frozen=True)
class ShadowDecisionReplayHistoryBoundaryV1:
    """Exact history records selected by a replayable decision prefix.

    The runtime's history reader is intentionally closed before replay.  This
    boundary keeps the selected append-only record identities, rather than a
    live connection, and verifies them again through a fresh read-only handle.
    A later source write therefore fails closed instead of silently changing a
    historical decision.
    """

    path: Path
    selections: tuple[tuple[str | int | None, ...], ...]
    records: tuple[tuple[str | int | SignalSourceHistoryRecordV1 | None, ...], ...]
    digest: str


class _ReplayHistoryReaderV1:
    """Read-only history facade constrained to a frozen selection boundary."""

    def __init__(self, boundary: ShadowDecisionReplayHistoryBoundaryV1) -> None:
        self._expected = {
            row[:-1]: row[-1] for row in boundary.records
        }
        self.query_count = 0

    def latest_at_or_before(
        self, *, component: str, chain: str, network: str,
        token_address: str, evaluated_at_utc: str, history_cut: int | None = None,
        market_snapshot_id: str | None = None,
    ) -> Any:
        key = (
            component, chain.lower(), network.lower(), token_address,
            canonical_utc(evaluated_at_utc),
            *((history_cut,) if history_cut is not None else ()),
            *((market_snapshot_id,) if market_snapshot_id is not None else ()),
        )
        if key not in self._expected:
            raise ShadowDecisionRuntimeSafetyErrorV1(
                "REPLAY_HISTORY_REQUEST_OUTSIDE_FROZEN_BOUNDARY"
            )
        self.query_count += 1
        return self._expected[key]

    def close(self) -> None:
        return None


def _freeze_history_boundary_v1(
    history: Any,
    triggers: tuple[ShadowDecisionTriggerV1, ...],
    *, check_budget: Callable[[], None] | None = None,
) -> ShadowDecisionReplayHistoryBoundaryV1 | None:
    """Capture the exact durable source records selected at every trigger T."""
    path = getattr(history, "path", None)
    if history is None:
        return None
    if path is None:
        raise ShadowDecisionRuntimeSafetyErrorV1("REPLAY_HISTORY_BOUNDARY_UNAVAILABLE")
    selections = {}
    records = {}
    for trigger in triggers:
        if check_budget is not None:
            check_budget()
        for component in MATERIALIZED_COMPONENTS_V1:
            key = (
                component, trigger.chain, trigger.network, trigger.token_address,
                trigger.evaluated_at_utc,
                *trigger.history_selection.values(),
            )
            if key in selections:
                continue
            record = history.latest_at_or_before(
                component=component, chain=trigger.chain, network=trigger.network,
                token_address=trigger.token_address,
                evaluated_at_utc=trigger.evaluated_at_utc,
                **trigger.history_selection,
            )
            selections[key] = None if record is None else record.record_id
            records[key] = record
    value = tuple((*key, record_id) for key, record_id in sorted(selections.items()))
    frozen_records = tuple((*key, record) for key, record in sorted(records.items()))
    return ShadowDecisionReplayHistoryBoundaryV1(
        path=Path(path).resolve(), selections=value, records=frozen_records,
        digest=canonical_digest({"selections": value}),
    )


def _risk_context_digest_value_v1(value: ShadowDecisionRiskContextsV1) -> dict[str, Any]:
    return {
        "system": None if value.system is None else value.system.to_dict(),
        "portfolio": None if value.portfolio is None else value.portfolio.to_dict(),
        "market": None if value.market is None else value.market.to_dict(),
        "position": None if value.position is None else value.position.to_dict(),
        "status": value.status.value,
        "missing_fields": tuple(item.value for item in value.missing_fields),
        "context_id": value.context_id,
        "available_at_utc": value.available_at_utc,
        "source_version": value.source_version,
        "known_fields": value.known_fields,
    }


@dataclass(frozen=True)
class ShadowDecisionReplayRiskBoundaryV1:
    selections: tuple[tuple[str, ShadowDecisionRiskContextsV1], ...]
    digest: str


class _ReplayRiskContextProviderV1:
    def __init__(self, boundary: ShadowDecisionReplayRiskBoundaryV1) -> None:
        self._contexts = dict(boundary.selections)
        self.query_count = 0

    def __call__(self, trigger: ShadowDecisionTriggerV1) -> ShadowDecisionRiskContextsV1:
        self.query_count += 1
        try:
            return self._contexts[trigger.trigger_id]
        except KeyError as exc:
            raise ShadowDecisionRuntimeSafetyErrorV1(
                "REPLAY_RISK_REQUEST_OUTSIDE_FROZEN_BOUNDARY"
            ) from exc


def _freeze_risk_boundary_v1(
    provider: Callable[[ShadowDecisionTriggerV1], ShadowDecisionRiskContextsV1],
    triggers: tuple[ShadowDecisionTriggerV1, ...],
    *, check_budget: Callable[[], None] | None = None,
) -> ShadowDecisionReplayRiskBoundaryV1:
    selected = []
    for trigger in triggers:
        if check_budget is not None:
            check_budget()
        selected.append((trigger.trigger_id, provider(trigger)))
    selections = tuple(selected)
    digest = canonical_digest({
        "selections": tuple(
            (trigger_id, _risk_context_digest_value_v1(contexts))
            for trigger_id, contexts in selections
        ),
    })
    return ShadowDecisionReplayRiskBoundaryV1(selections, digest)


@dataclass(frozen=True)
class ShadowDecisionReplaySnapshotV1:
    """Immutable source boundary for an offline runtime replay."""

    config: ShadowDecisionRuntimeConfigV1
    code_head: str
    triggers: tuple[ShadowDecisionTriggerV1, ...]
    expected_rows: tuple[tuple[str, str, str, str, str, str, str, str], ...]
    history_boundary: ShadowDecisionReplayHistoryBoundaryV1 | None
    risk_boundary: ShadowDecisionReplayRiskBoundaryV1
    digest: str
    signal_boundary: SignalReplayBoundaryV1 | None = None


@dataclass(frozen=True)
class SignalReplayDispositionV1:
    trigger: ShadowDecisionTriggerV1
    position: int
    frontier_generation: int | None
    assessed_at_utc: str
    ledger_row: tuple[str, str, str, str, str, str, str, str] | None
    expiration: Mapping[str, Any] | None
    load_rejection: Mapping[str, Any] | None = None

    def digest_after(self, previous: str | None) -> str:
        return canonical_digest({
            "previous": previous, "trigger_id": self.trigger.trigger_id,
            "position": self.position, "frontier_generation": self.frontier_generation,
            "assessed_at_utc": self.assessed_at_utc, "ledger_row": self.ledger_row,
            "expiration": self.expiration,
            **({"load_rejection": self.load_rejection} if self.load_rejection is not None else {}),
        })


@dataclass(frozen=True)
class SignalReplayBoundaryV1:
    start_position: int
    start_sequence: int
    start_digest: str | None
    dispositions: tuple[SignalReplayDispositionV1, ...]

    def prefix(self) -> dict[str, Any]:
        digest = self.start_digest
        for row in self.dispositions:
            digest = row.digest_after(digest)
        return {"verified_position": self.start_position + len(self.dispositions),
                "verified_signal_digest": digest}


def read_signal_replay_prefix_v1(root: Path) -> dict[str, Any]:
    path = root / "signal-replay-prefix.json"
    if not path.is_file():
        return {"verified_position": 0, "verified_signal_digest": None}
    return json.loads(path.read_text(encoding="utf-8"))


def _replay_snapshot_digest(
    *, config, triggers, expected_rows, history_boundary, risk_boundary, signal_boundary,
) -> str:
    return canonical_digest({
        "trigger_ids": tuple(trigger.trigger_id for trigger in triggers),
        "expected_rows": expected_rows,
        "history_boundary_digest": None if history_boundary is None else history_boundary.digest,
        "risk_boundary_digest": risk_boundary.digest,
        **({"signal_boundary": signal_boundary.prefix(), "start_position": signal_boundary.start_position,
            "start_sequence": signal_boundary.start_sequence, "start_digest": signal_boundary.start_digest,
            "policy_fingerprint": config.policy_fingerprint}
           if signal_boundary is not None else {}),
    })


def build_shadow_decision_replay_snapshot_v1(
    *, config: ShadowDecisionRuntimeConfigV1, code_head: str,
    triggers: Iterable[ShadowDecisionTriggerV1],
    expected_rows: Iterable[tuple[str, str, str, str, str, str, str, str]],
    signal_boundary: SignalReplayBoundaryV1 | None = None,
    check_budget: Callable[[], None] | None = None,
) -> ShadowDecisionReplaySnapshotV1:
    """Build a detached immutable replay boundary from durable inputs only.

    This is deliberately usable after the source runtime has closed: callers
    supply the canonical triggers and ledger rows and this function freezes the
    exact history record selected for every component at each evaluation T.
    """
    trigger_rows = tuple(triggers)
    expected = tuple(expected_rows)
    if not config.runtime_policy.verified_dispositions_enabled:
        if signal_boundary is not None or len(trigger_rows) != len(expected):
            raise ShadowDecisionRuntimeSafetyErrorV1("REPLAY_SOURCE_COUNT_MISMATCH")
        survivors = trigger_rows
    elif signal_boundary is None:
        raise ShadowDecisionRuntimeSafetyErrorV1("REPLAY_SIGNAL_PROOF_REQUIRED")
    else:
        survivors = tuple(row.trigger for row in signal_boundary.dispositions if row.ledger_row is not None)
        if (trigger_rows != tuple(row.trigger for row in signal_boundary.dispositions)
                or expected != tuple(row.ledger_row for row in signal_boundary.dispositions
                                     if row.ledger_row is not None)):
            raise ShadowDecisionRuntimeSafetyErrorV1("REPLAY_SIGNAL_PROOF_MISMATCH")
    if len(survivors) != len(expected):
        raise ShadowDecisionRuntimeSafetyErrorV1("REPLAY_SOURCE_COUNT_MISMATCH")
    history_boundary = _freeze_history_boundary_v1(
        config.repositories.history, survivors, check_budget=check_budget,
    )
    risk_boundary = _freeze_risk_boundary_v1(
        config.risk_context_provider, survivors, check_budget=check_budget,
    )
    digest = _replay_snapshot_digest(
        config=config, triggers=trigger_rows, expected_rows=expected, history_boundary=history_boundary,
        risk_boundary=risk_boundary, signal_boundary=signal_boundary,
    )
    return ShadowDecisionReplaySnapshotV1(
        config=config, code_head=code_head, triggers=trigger_rows,
        expected_rows=expected, history_boundary=history_boundary,
        risk_boundary=risk_boundary, digest=digest, signal_boundary=signal_boundary,
    )


def _replay_row_v1(entry: Any) -> tuple[str, str, str, str, str, str, str, str]:
    return (
        entry.content.evaluation_id, entry.content.materialization_digest,
        entry.content.fusion_input_digest, entry.content.fusion_result_digest,
        entry.content.decision_digest, entry.content.risk_decision_digest,
        entry.ledger_entry_id, entry.entry_hash,
    )


def _signal_source_dispositions(
    source: ShadowDecisionRuntimeV1, *, canonical: bool, after_position: int = 0,
    after_sequence: int = 0, limit: int | None = None, sealed: bool = False,
    check_budget: Callable[[], None] | None = None,
) -> tuple[tuple[SignalReplayDispositionV1, ...], int]:
    """Read a bounded closed prefix, or verify the complete sealed source."""
    validity = source.config.runtime_policy.signal_validity_seconds
    fingerprint = source.config.policy_fingerprint
    floor = source.state.signal_clock_floor()
    frontier = source.state.signal_frontier_header() if canonical else None
    frontier_count = 0 if frontier is None else frontier["durable_trigger_count"]
    rows = source.state.signal_replay_rows(
        canonical=canonical, after_position=after_position, limit=-1 if limit is None else limit,
    )
    sequence = after_sequence
    total = source.ledger.entries_total
    if canonical and len(rows) != (frontier_count - after_position if limit is None else min(
        limit, frontier_count - after_position,
    )):
        raise ShadowDecisionRuntimeSafetyErrorV1("REPLAY_SIGNAL_MISSING_FRONTIER_POSITION")
    if not 0 <= after_sequence <= min(after_position, total) or (
        canonical and not 0 <= after_position <= frontier_count
    ):
        raise ShadowDecisionRuntimeSafetyErrorV1("REPLAY_SIGNAL_PREFIX_OUT_OF_RANGE")
    if not canonical:
        ledger_order = {
            entry.content.evaluation_id: entry.sequence for entry in source.ledger.entries()
        }
        rows = tuple(sorted(rows, key=lambda row: (
            ledger_order.get(row["evaluation_id"], total + 1), row["trigger_id"],
        )))
    result = []
    previous_key = None
    for position, row in enumerate(rows, start=after_position + 1):
        if check_budget is not None:
            check_budget()
        trigger = ShadowDecisionTriggerV1.from_dict(json.loads(row["trigger_json"]))
        generation = row["closed_generation"]
        key = (trigger.evaluated_at_utc, trigger.durable_order, trigger.trigger_kind.value, trigger.trigger_id)
        if (
            trigger.trigger_id != row["trigger_id"] or row["signal_at_utc"] != trigger.evaluated_at_utc
            or row["policy_fingerprint"] != fingerprint
            or row["evaluation_id"] != shadow_decision_evaluation_id_v1(trigger, policy_fingerprint=fingerprint)
            or (canonical and (
                row["closed_position"] != position or not 0 < (generation or 0) <= frontier["generation"]
                or position > frontier_count or (previous_key is not None and key <= previous_key)
            ))
        ):
            raise ShadowDecisionRuntimeSafetyErrorV1("REPLAY_SIGNAL_SOURCE_IDENTITY_MISMATCH")
        previous_key = key
        rejection = None
        if row["state"] == "NOT_ADMITTED_LOAD":
            receipt = None
            rejection = source.state.load_rejection_receipt(trigger, row)
            if source.ledger.list_by_evaluation_id(row["evaluation_id"]):
                raise ShadowDecisionRuntimeSafetyErrorV1("REPLAY_LOAD_REJECTED_LEDGER_EFFECT")
            assessed_at = rejection["assessed_at_utc"]
            ledger_row = None
        elif row["state"] == "EXPIRED":
            receipt = source.state.expiration_receipt(trigger, row)
            if source.ledger.list_by_evaluation_id(row["evaluation_id"]):
                raise ShadowDecisionRuntimeSafetyErrorV1("REPLAY_EXPIRED_LEDGER_EFFECT")
            assessed_at = receipt["assessed_at_utc"]
            ledger_row = None
        elif row["state"] == "LEDGER_COMMITTED":
            receipt = None
            assessed_at = row["attempt_boundary_utc"]
            entry = source.ledger.get_by_entry_id(row["ledger_entry_id"])
            sequence += 1
            if (
                entry is None or entry.sequence != sequence
                or entry.content.evaluation_id != row["evaluation_id"]
                or row["admission_state"] != "COMMITTED"
                or row["attempt_count"] < 1
                or row["expected_ledger_entry_id"] != entry.ledger_entry_id
                or row["expected_content_digest"] != canonical_digest(entry.content.to_dict())
                or assessed_at is None or canonical_utc(assessed_at) != assessed_at
                or (validity is not None and not
                    timedelta(0) <= signal_age_v1(trigger, assessed_at) <= timedelta(seconds=validity))
            ):
                raise ShadowDecisionRuntimeSafetyErrorV1("REPLAY_SIGNAL_LEDGER_LINK_MISMATCH")
            ledger_row = _replay_row_v1(entry)
        else:
            if sealed or sequence != total or (canonical and source.state.closed_expiration_after(position)):
                raise ShadowDecisionRuntimeSafetyErrorV1("REPLAY_SIGNAL_UNRESOLVED_GAP")
            break
        if validity is not None and rejection is None and (floor is None or assessed_at > floor):
            raise ShadowDecisionRuntimeSafetyErrorV1("REPLAY_SIGNAL_ASSESSMENT_OUTSIDE_CLOCK")
        result.append(SignalReplayDispositionV1(
            trigger, position, generation, assessed_at, ledger_row, receipt, rejection,
        ))
    reached_frontier = canonical and after_position + len(rows) == frontier_count
    if (reached_frontier or limit is None or len(rows) < limit) and sequence != total:
        raise ShadowDecisionRuntimeSafetyErrorV1("REPLAY_SIGNAL_LEDGER_COUNT_MISMATCH")
    if sealed:
        source.state.verify_load_counts()
        ids = tuple(sorted(row.trigger.trigger_id for row in result))
        if ids != tuple(sorted(source.state.known_trigger_ids())) or len(set(ids)) != len(ids):
            raise ShadowDecisionRuntimeSafetyErrorV1("REPLAY_SIGNAL_DISJOINT_RUNTIME_INPUT")
        if canonical:
            identity_digest = canonical_digest({"identities": ids})
            published = source.state.publication_frontier()
            if (
                (published is None and ids)
                or (published is not None and (
                    published["durable_trigger_count"] != len(ids) or published["trigger_ids"] != ids
                    or published["identity_digest"] != identity_digest
                    or tuple(published[name] for name in (
                        "max_evaluated_at_utc", "max_durable_order", "max_trigger_kind", "max_trigger_id",
                    )) != (previous_key if ids else (None,) * 4)
                ))
            ):
                raise ShadowDecisionRuntimeSafetyErrorV1("REPLAY_SIGNAL_FRONTIER_MISMATCH")
        elif source.state.signal_frontier_header() is not None:
            raise ShadowDecisionRuntimeSafetyErrorV1("REPLAY_SIGNAL_UNBOUND_FRONTIER")
        expected_cursors = {}
        for disposition in result:
            if disposition.ledger_row is None:
                continue
            trigger = disposition.trigger
            identity = (trigger.chain, trigger.network, trigger.token_address)
            key = (trigger.evaluated_at_utc, trigger.durable_order, trigger.trigger_id)
            prior = expected_cursors.get(identity)
            if prior is None or key > prior[:3]:
                expected_cursors[identity] = (*key, disposition.ledger_row[0], disposition.ledger_row[6])
        cursors = {
            (row["chain"], row["network"], row["token_address"]): (
                row["evaluated_at_utc"], row["durable_order"], row["trigger_id"],
                row["evaluation_id"], row["ledger_entry_id"],
            ) for row in source.state.cursors()
        }
        if cursors != expected_cursors or source.state.runtime_item_count() != len(ids):
            raise ShadowDecisionRuntimeSafetyErrorV1("REPLAY_SIGNAL_RUNTIME_INVARIANT")
        if result and canonical and isinstance(source.trigger_source, _JsonlTriggerSourceV1):
            source.trigger_source.verify_signal_members(tuple(result))
    return tuple(result), sequence


def verify_sealed_signal_prefix_v1(
    source: ShadowDecisionRuntimeV1, *, position: int, sequence: int, digest: str | None,
    check_budget: Callable[[], None] | None = None,
) -> dict[str, Any]:
    """Verify all source links and rebind a previously verified rolling prefix."""
    rows, head_sequence = _signal_source_dispositions(source, canonical=True, sealed=True, check_budget=check_budget)
    verified = rows[:position]
    proof = SignalReplayBoundaryV1(0, 0, None, verified).prefix()
    if (
        proof != {"verified_position": position, "verified_signal_digest": digest}
        or sum(row.ledger_row is not None for row in verified) != sequence
    ):
        raise ShadowDecisionRuntimeSafetyErrorV1("REPLAY_SIGNAL_PREFIX_CHANGED")
    return _sealed_signal_head(source, rows, head_sequence)


def _sealed_signal_head(source, rows, head_sequence):
    return {
        **SignalReplayBoundaryV1(0, 0, None, rows).prefix(),
        "sequence": head_sequence, "expired_count": sum(row.expiration is not None for row in rows),
        **({"not_admitted_load": sum(row.load_rejection is not None for row in rows)}
           if source.config.runtime_policy.max_runtime_queued_triggers is not None else {}),
    }


def replay_segment_content_v1(snapshot, check_budget=None):
    """Include actual selected payloads, not just history IDs and ledger heads."""
    digest = hashlib.sha256()

    def update(value):
        if check_budget is not None:
            check_budget()
        digest.update(canonical_json(value).encode("utf-8") + b"\n")

    update({"snapshot_digest": snapshot.digest})
    for trigger in snapshot.triggers:
        update({"trigger": trigger.to_dict()})
    if snapshot.history_boundary is not None:
        for *_, record in snapshot.history_boundary.records:
            update({"record": None if record is None else {**vars(record), "payload": dict(record.payload)}})
    return digest.hexdigest()


def freeze_close_signal_replay_v1(source, segments, *, check_budget):
    """Rebind rolling segments to one sealed source read, then freeze the tail."""
    rows, sequence = _signal_source_dispositions(source, canonical=True, sealed=True, check_budget=check_budget)
    if isinstance(source.trigger_source, _JsonlTriggerSourceV1):
        source.trigger_source.verify_signal_members(rows)
    position, entries, digest = 0, 0, None
    for segment in segments:
        end = segment["position"]
        if type(end) is not int or not position < end <= len(rows):
            position, entries, digest = 0, 0, None
            break
        prefix = _snapshot_signal_dispositions(
            source, rows[position:end], after_position=position, after_sequence=entries,
            prefix_digest=digest, check_budget=check_budget,
        )
        if replay_segment_content_v1(prefix, check_budget) != segment["digest"]:
            position, entries, digest = 0, 0, None
            break
        position = end
        entries += len(prefix.expected_rows)
        digest = prefix.signal_boundary.prefix()["verified_signal_digest"]
    snapshot = _snapshot_signal_dispositions(
        source, rows[position:], after_position=position, after_sequence=entries,
        prefix_digest=digest, check_budget=check_budget,
    )
    return snapshot, _sealed_signal_head(source, rows, sequence)


def validate_signal_intake_frontier_v1(source: ShadowDecisionRuntimeV1, intake: DecisionTriggerSourceSnapshotV1) -> None:
    published = source.state.publication_frontier()
    ids = tuple(sorted(trigger.trigger_id for trigger in intake.triggers))
    if (
        intake.frontier is None or published is None
        or ids != intake.frontier["trigger_ids"] or ids != published["trigger_ids"]
        or intake.frontier["identity_digest"] != canonical_digest({"identities": ids})
        or any(intake.frontier[name] != published[name] for name in (
            "generation", "durable_trigger_count", "identity_digest", "max_evaluated_at_utc",
            "max_durable_order", "max_trigger_kind", "max_trigger_id", "producer_closed_at_utc",
        ))
    ):
        raise ShadowDecisionRuntimeSafetyErrorV1("REPLAY_SIGNAL_INTAKE_FRONTIER_MISMATCH")


def _snapshot_signal_dispositions(
    source: ShadowDecisionRuntimeV1, dispositions: tuple[SignalReplayDispositionV1, ...],
    *, after_position: int = 0, after_sequence: int = 0, prefix_digest: str | None = None,
    check_budget: Callable[[], None] | None = None,
) -> ShadowDecisionReplaySnapshotV1:
    return build_shadow_decision_replay_snapshot_v1(
        config=source.config, code_head=source.code_head,
        triggers=(row.trigger for row in dispositions),
        expected_rows=(row.ledger_row for row in dispositions if row.ledger_row is not None),
        signal_boundary=SignalReplayBoundaryV1(after_position, after_sequence, prefix_digest, dispositions),
        check_budget=check_budget,
    )


def snapshot_shadow_decision_segment_for_replay_v1(
    source: ShadowDecisionRuntimeV1, *, after_sequence: int, limit: int | None = None,
    after_position: int = 0, prefix_digest: str | None = None,
    check_budget: Callable[[], None] | None = None,
) -> tuple[ShadowDecisionReplaySnapshotV1, int]:
    """Freeze the next committed ledger segment of ``source`` for incremental replay.

    Segments follow source ledger order, which is the canonical publication
    order, and freeze history/risk inputs for those triggers only.  Returns the
    snapshot and the last source sequence it covers.
    """
    if source.config.runtime_policy.verified_dispositions_enabled:
        if not source._canonical_publication:
            raise ShadowDecisionRuntimeSafetyErrorV1("REPLAY_SIGNAL_ROLLING_REQUIRES_CANONICAL_FRONTIER")
        rows, last = _signal_source_dispositions(
            source, canonical=True, after_position=after_position, after_sequence=after_sequence, limit=limit,
            check_budget=check_budget,
        )
        if rows and isinstance(source.trigger_source, _JsonlTriggerSourceV1):
            source.trigger_source.verify_signal_members(rows)
        return _snapshot_signal_dispositions(
            source, rows, after_position=after_position, after_sequence=after_sequence, prefix_digest=prefix_digest,
            check_budget=check_budget,
        ), last
    entries = source.ledger.entries_after(after_sequence, limit=limit)
    triggers = []
    for entry in entries:
        if check_budget is not None:
            check_budget()
        item = source.state.get_item(entry.content.evaluation_id)
        if item is None or item.ledger_entry_id != entry.ledger_entry_id:
            raise ShadowDecisionRuntimeSafetyErrorV1("REPLAY_SEGMENT_SOURCE_UNLINKED")
        triggers.append(item.trigger)
    snapshot = build_shadow_decision_replay_snapshot_v1(
        config=source.config, code_head=source.code_head, triggers=triggers,
        expected_rows=tuple(_replay_row_v1(entry) for entry in entries),
        check_budget=check_budget,
    )
    return snapshot, (entries[-1].sequence if entries else after_sequence)


def snapshot_shadow_decision_runtime_for_replay_v1(
    source: ShadowDecisionRuntimeV1, *, check_budget=None,
) -> ShadowDecisionReplaySnapshotV1:
    """Capture a replay boundary only after source decision work is quiescent."""
    stats = source.state.compact_stats(now_utc=canonical_utc(source.now()))
    if stats["pending"] or stats["failed"] or stats["ledger_pending"]:
        raise ShadowDecisionRuntimeSafetyErrorV1("REPLAY_SOURCE_NOT_QUIESCENT")
    if source.config.runtime_policy.verified_dispositions_enabled:
        rows, _sequence = _signal_source_dispositions(
            source, canonical=source._canonical_publication or source.state.signal_frontier_header() is not None,
            sealed=True, check_budget=check_budget,
        )
        return _snapshot_signal_dispositions(source, rows, check_budget=check_budget)
    triggers = source.state.all_triggers()
    expected_rows = tuple((
        entry.content.evaluation_id, entry.content.materialization_digest,
        entry.content.fusion_input_digest, entry.content.fusion_result_digest,
        entry.content.decision_digest, entry.content.risk_decision_digest,
        entry.ledger_entry_id, entry.entry_hash,
    ) for entry in source.ledger.entries())
    if len(triggers) != len(expected_rows):
        raise ShadowDecisionRuntimeSafetyErrorV1("REPLAY_SOURCE_COUNT_MISMATCH")
    return build_shadow_decision_replay_snapshot_v1(
        config=source.config, code_head=source.code_head, triggers=triggers,
        expected_rows=expected_rows, check_budget=check_budget,
    )


def _validate_signal_replay_snapshot(snapshot: ShadowDecisionReplaySnapshotV1) -> None:
    policy = snapshot.config.runtime_policy
    validity = policy.signal_validity_seconds
    boundary = snapshot.signal_boundary
    if boundary is None or not policy.verified_dispositions_enabled:
        raise ShadowDecisionRuntimeSafetyErrorV1("REPLAY_SIGNAL_PROOF_REQUIRED")
    if snapshot.digest != _replay_snapshot_digest(
        config=snapshot.config, triggers=snapshot.triggers, expected_rows=snapshot.expected_rows,
        history_boundary=snapshot.history_boundary, risk_boundary=snapshot.risk_boundary,
        signal_boundary=boundary,
    ) or (
        snapshot.triggers != tuple(row.trigger for row in boundary.dispositions)
        or snapshot.expected_rows != tuple(row.ledger_row for row in boundary.dispositions
                                           if row.ledger_row is not None)
        or len({trigger.trigger_id for trigger in snapshot.triggers}) != len(snapshot.triggers)
    ):
        raise ShadowDecisionRuntimeSafetyErrorV1("REPLAY_SIGNAL_SNAPSHOT_CONTRADICTION")
    fingerprint = snapshot.config.policy_fingerprint
    for position, row in enumerate(boundary.dispositions, start=boundary.start_position + 1):
        if (
            row.position != position
            or sum(value is not None for value in (row.expiration, row.ledger_row, row.load_rejection)) != 1
            or canonical_utc(row.assessed_at_utc) != row.assessed_at_utc
        ):
            raise ShadowDecisionRuntimeSafetyErrorV1("REPLAY_SIGNAL_DISPOSITION_CONTRADICTION")
        if row.load_rejection is not None:
            expected = load_rejection_receipt_v1(
                row.trigger, policy_fingerprint=fingerprint,
                assessed_at_utc=row.assessed_at_utc, limit=policy.max_runtime_queued_triggers,
                queued_at_admission=row.load_rejection["queued_at_admission"],
                generation=row.load_rejection["runtime_generation"],
            )
            if canonical_digest(expected) != canonical_digest(row.load_rejection):
                raise ShadowDecisionRuntimeSafetyErrorV1("REPLAY_INVALID_LOAD_REJECTION_RECEIPT")
        elif row.expiration is not None:
            if validity is None:
                raise ShadowDecisionRuntimeSafetyErrorV1("REPLAY_EXPIRATION_POLICY_REQUIRED")
            expected = signal_expiration_receipt_v1(
                row.trigger, policy_fingerprint=fingerprint,
                assessed_at_utc=row.assessed_at_utc, validity_seconds=validity,
            )
            if canonical_digest(expected) != canonical_digest(row.expiration):
                raise ShadowDecisionRuntimeSafetyErrorV1("REPLAY_INVALID_EXPIRATION_RECEIPT")
        elif (
            row.ledger_row[0] != shadow_decision_evaluation_id_v1(row.trigger, policy_fingerprint=fingerprint)
            or (validity is not None and not
                timedelta(0) <= signal_age_v1(row.trigger, row.assessed_at_utc) <= timedelta(seconds=validity))
        ):
            raise ShadowDecisionRuntimeSafetyErrorV1("REPLAY_INELIGIBLE_SURVIVING_SIGNAL")


def replay_shadow_decision_runtime_v1(
    source: ShadowDecisionRuntimeV1 | None = None, *, replay_root: str | Path,
    allow_test_root: bool = False,
    snapshot: ShadowDecisionReplaySnapshotV1 | None = None,
    timeout_seconds: float = 300.0,
    no_progress_seconds: float = 60.0,
    progress_callback: Callable[[dict[str, Any]], None] | None = None,
    monotonic: Callable[[], float] = time.monotonic,
    incremental: bool = False,
) -> dict[str, Any]:
    """Replay an immutable source boundary with bounded, durable progress.

    With ``incremental`` the replay root persists between calls: each call
    replays one segment (the snapshot's triggers) on top of the segments
    already replayed there, and compares only the ledger rows it appends.
    Parents and token history therefore come from the replayed prefix, so a
    chain of MATCH segments proves the same as one full replay.
    """
    if snapshot is None:
        if source is None:
            raise ValueError("source or snapshot is required")
        snapshot = snapshot_shadow_decision_runtime_for_replay_v1(source)
    if timeout_seconds <= 0 or no_progress_seconds <= 0:
        raise ValueError("replay timeouts must be positive")
    signal_boundary = snapshot.signal_boundary
    if signal_boundary is not None or snapshot.config.runtime_policy.verified_dispositions_enabled:
        _validate_signal_replay_snapshot(snapshot)
    triggers = snapshot.triggers
    started = monotonic()
    last_progress = started
    previous_processed = 0
    started_at = _utc_now()

    def progress(*, status: str, processed: int, cycle: int | None,
                 last: Mapping[str, Any] | None,
                 error: Mapping[str, Any] | None = None) -> dict[str, Any]:
        nonlocal last_progress, previous_processed
        current = monotonic()
        advanced = processed > previous_processed
        if advanced:
            last_progress = current
        value = {
            "schema_version": "m3m3-shadow-decision-runtime-replay-progress/v1",
            "replay_started_at": started_at,
            "replay_total_entries": len(triggers),
            "replay_processed_entries": processed,
            "replay_remaining_entries": len(triggers) - processed,
            "replay_last_sequence": cycle,
            "replay_last_entry_id": None if last is None else last.get("ledger_entry_id"),
            "replay_last_progress_at": _utc_now() if advanced else None,
            "replay_rate_entries_per_sec": (
                0.0 if current == started else round(processed / (current - started), 6)
            ),
            "replay_no_progress_seconds": round(current - last_progress, 6),
            "replay_status": status,
            "source_snapshot_digest": snapshot.digest,
            "error": None if error is None else dict(error),
        }
        previous_processed = processed
        if progress_callback is not None:
            progress_callback(value)
        return value

    progress(status="RUNNING", processed=0, cycle=None, last=None)
    replay_history: _ReplayHistoryReaderV1 | None = None
    replay_risk = _ReplayRiskContextProviderV1(snapshot.risk_boundary)
    config = snapshot.config
    if snapshot.history_boundary is not None:
        replay_history = _ReplayHistoryReaderV1(snapshot.history_boundary)
        config = replace(
            config,
            repositories=replace(config.repositories, history=replay_history),
        )
    config = replace(config, risk_context_provider=replay_risk)
    try:
        with ShadowDecisionRuntimeV1(
            root=replay_root, config=config, allow_test_root=allow_test_root,
            code_head=snapshot.code_head, canonical_publication=True,
            sqlite_synchronous="NORMAL" if incremental else "OFF",
            sqlite_journal_mode="WAL" if incremental else "MEMORY",
        ) as replay:
            replay._latencies["end_to_end"].retain_all = True  # percentiles need every value
            start_sequence = replay.ledger.entries_total if incremental else 0
            try:
                if signal_boundary is not None:
                    prefix = read_signal_replay_prefix_v1(replay.paths.root)
                    if start_sequence != signal_boundary.start_sequence or prefix != {
                        "verified_position": signal_boundary.start_position,
                        "verified_signal_digest": signal_boundary.start_digest,
                    } or (not incremental and signal_boundary.start_position != 0):
                        raise ShadowDecisionRuntimeSafetyErrorV1("REPLAY_SIGNAL_WORKSPACE_PREFIX_MISMATCH")
                    for row in signal_boundary.dispositions:
                        if monotonic() - started >= timeout_seconds:
                            raise TimeoutError("REPLAY_TIMEOUT")
                        if monotonic() - last_progress >= no_progress_seconds:
                            raise TimeoutError("REPLAY_NO_PROGRESS_TIMEOUT")
                        last = None
                        if row.ledger_row is not None:
                            item = replay.state.admit_trigger(row.trigger, now_utc=row.assessed_at_utc)
                            last = replay._process_item(item, now_utc=row.assessed_at_utc, crash_point=None)
                        processed = row.position - signal_boundary.start_position
                        progress(
                            status="COMPLETE" if processed == len(triggers) else "RUNNING",
                            processed=processed, cycle=row.position, last=last,
                        )
                    if not triggers:
                        progress(status="COMPLETE", processed=0, cycle=None, last=None)
                    replay.state.set_reconciled_ledger_sequence(replay.ledger.entries_total)
                else:
                    for trigger in triggers:
                        if monotonic() - started >= timeout_seconds:
                            raise TimeoutError("REPLAY_TIMEOUT")
                        replay.admit(trigger)
                    frontier_triggers = replay.state.all_triggers() if incremental else triggers
                    trigger_ids = tuple(sorted(trigger.trigger_id for trigger in frontier_triggers))
                    replay.state.close_publication_frontier(
                        trigger_ids=trigger_ids,
                        identity_digest=canonical_digest({"identities": trigger_ids}),
                        producer_closed_at_utc=max(
                            (trigger.evaluated_at_utc for trigger in frontier_triggers), default=_utc_now(),
                        ),
                    )
                    per_cycle = max(1, snapshot.config.runtime_policy.max_evaluations_per_cycle)
                    maximum_cycles = max(
                        1, ((len(triggers) + per_cycle - 1) // per_cycle)
                        * (snapshot.config.runtime_policy.max_retries + 2),
                    )
                    replay_now = max(
                        (trigger.evaluated_at_utc for trigger in triggers), default=_utc_now(),
                    )
                    compact: dict[str, Any] = {}
                    def should_yield() -> bool:
                        return monotonic() - started >= timeout_seconds

                    for _ in range(maximum_cycles):
                        if should_yield():
                            raise TimeoutError("REPLAY_TIMEOUT")
                        compact = replay.process_cycle(
                            now_utc=replay_now, record_telemetry=False, drain_all=False,
                            batch_admission_refill=True, should_yield=should_yield,
                        )
                        if compact.get("deadline_reached"):
                            raise TimeoutError("REPLAY_TIMEOUT")
                        processed = compact["states"].get("LEDGER_COMMITTED", 0) - start_sequence
                        progress(
                            status="COMPLETE" if compact["pending"] == 0 else "RUNNING",
                            processed=processed, cycle=compact["cycle"],
                            last=compact.get("last_committed"),
                        )
                        if compact["failed"]:
                            raise ShadowDecisionRuntimeSafetyErrorV1("REPLAY_RUNTIME_FAILED")
                        if compact["pending"] == 0:
                            break
                        if monotonic() - last_progress >= no_progress_seconds:
                            raise TimeoutError("REPLAY_NO_PROGRESS_TIMEOUT")
                    else:
                        raise TimeoutError("REPLAY_CYCLE_LIMIT")
            except BaseException as error:
                compact = replay.state.compact_stats(now_utc=max(
                    (trigger.evaluated_at_utc for trigger in triggers), default=_utc_now(),
                ))
                progress(
                    status="TIMED_OUT" if isinstance(error, TimeoutError) else "FAILED",
                    processed=compact["states"].get("LEDGER_COMMITTED", 0) - start_sequence,
                    cycle=replay.state.current_cycle(), last=compact.get("last_committed"),
                    error={"exception_type": type(error).__name__, "message": str(error)},
                )
                raise
            actual_rows = tuple((
                entry.content.evaluation_id, entry.content.materialization_digest,
                entry.content.fusion_input_digest, entry.content.fusion_result_digest,
                entry.content.decision_digest, entry.content.risk_decision_digest,
                entry.ledger_entry_id, entry.entry_hash,
            ) for entry in replay.ledger.entries_after(start_sequence))
            signal_prefix = {} if signal_boundary is None else signal_boundary.prefix()
            if signal_boundary is not None and snapshot.expected_rows == actual_rows:
                _atomic_json(replay.paths.root / "signal-replay-prefix.json", signal_prefix)
            head_sequence = replay.ledger.entries_total
            elapsed_seconds = monotonic() - started
            latency_values = sorted(replay._latencies["end_to_end"].values())

            def percentile(values: list[float], ratio: float) -> float:
                if not values:
                    return 0.0
                index = min(len(values) - 1, max(0, math.ceil(len(values) * ratio) - 1))
                return round(values[index], 6)

            return {
                "schema_version": "m3m3-shadow-decision-runtime-replay/v1",
                "status": "MATCH" if snapshot.expected_rows == actual_rows else "DIVERGED",
                "expected_count": len(snapshot.expected_rows), "actual_count": len(actual_rows),
                **({**signal_prefix, "expired_count": sum(row.expiration is not None
                    for row in signal_boundary.dispositions)} if signal_boundary is not None else {}),
                **({"not_admitted_load": sum(row.load_rejection is not None
                    for row in signal_boundary.dispositions)}
                   if config.runtime_policy.max_runtime_queued_triggers is not None else {}),
                "start_sequence": start_sequence, "head_sequence": head_sequence,
                "head_entry_hash": actual_rows[-1][7] if actual_rows else None,
                "source_snapshot_digest": snapshot.digest,
                "history_boundary_digest": (
                    None if snapshot.history_boundary is None else snapshot.history_boundary.digest
                ),
                "evaluation_id_match": tuple(row[0] for row in snapshot.expected_rows)
                == tuple(row[0] for row in actual_rows),
                "materialization_digest_match": tuple(row[1] for row in snapshot.expected_rows)
                == tuple(row[1] for row in actual_rows),
                "fusion_input_digest_match": tuple(row[2] for row in snapshot.expected_rows)
                == tuple(row[2] for row in actual_rows),
                "fusion_digest_match": tuple(row[3] for row in snapshot.expected_rows)
                == tuple(row[3] for row in actual_rows),
                "decision_digest_match": tuple(row[4] for row in snapshot.expected_rows)
                == tuple(row[4] for row in actual_rows),
                "risk_digest_match": tuple(row[5] for row in snapshot.expected_rows)
                == tuple(row[5] for row in actual_rows),
                "ledger_entry_id_match": tuple(row[6] for row in snapshot.expected_rows)
                == tuple(row[6] for row in actual_rows),
                "entry_hash_match": tuple(row[7] for row in snapshot.expected_rows)
                == tuple(row[7] for row in actual_rows),
                "performance": {
                    "elapsed_seconds": round(elapsed_seconds, 6),
                    "evaluations_per_second": (
                        0.0 if elapsed_seconds <= 0 else round(len(actual_rows) / elapsed_seconds, 6)
                    ),
                    "per_evaluation_latency_ms_p50": percentile(latency_values, 0.50),
                    "per_evaluation_latency_ms_p95": percentile(latency_values, 0.95),
                    "history_query_count": (
                        0 if replay_history is None else replay_history.query_count
                    ),
                    "risk_context_query_count": replay_risk.query_count,
                    "risk_boundary_digest": snapshot.risk_boundary.digest,
                    "worker_pid": os.getpid(),
                },
            }
    finally:
        if replay_history is not None:
            replay_history.close()


class _JsonRiskContextProviderV1:
    """Read explicit versioned risk snapshots at or before the trigger time."""

    def __init__(self, path: str | Path):
        self.path = Path(path).resolve()
        self.durable_state = self.path.parent / "bridge-state.sqlite3"

    def _load_payload(self, trigger: ShadowDecisionTriggerV1) -> dict[str, Any]:
        if not self.durable_state.is_file():
            return json.loads(self.path.read_text(encoding="utf-8"))
        connection = sqlite3.connect(
            f"file:{self.durable_state.as_posix()}?mode=ro", uri=True,
            timeout=30,
        )
        try:
            connection.execute("PRAGMA query_only=ON")
            row = connection.execute(
                """SELECT context_id,trigger_id,chain,network,token_address,
                          available_at_utc,complete,missing_fields_json,payload_json
                   FROM decision_intake_risk_context_v1 WHERE trigger_id=?""",
                (trigger.trigger_id,),
            ).fetchone()
        finally:
            connection.close()
        records: list[dict[str, Any]] = []
        incomplete: list[dict[str, Any]] = []
        if row is not None:
            payload = {} if row[8] is None else json.loads(row[8])
            item = {
                "context_id": row[0], "trigger_id": row[1],
                "chain": row[2], "network": row[3],
                "token_address": row[4], "available_at_utc": row[5],
                "missing_fields": json.loads(row[7]),
            }
            if bool(row[6]):
                item.update(payload)
                records.append(item)
            else:
                item.update({
                    "source_version": "m3m3-shadow-decision-risk-contexts/v1",
                    "known_fields": payload.get("known_fields", {}),
                    "provenance": payload.get("provenance", {}),
                })
                incomplete.append(item)
        return {
            "schema_version": "m3m3-shadow-decision-risk-contexts/v1",
            "records": records, "incomplete_records": incomplete,
        }

    @staticmethod
    def _identity_matches(row: dict[str, Any], trigger: ShadowDecisionTriggerV1) -> bool:
        return (
            row.get("chain") == trigger.chain
            and row.get("network") == trigger.network
            and row.get("token_address") == trigger.token_address
        )

    @staticmethod
    def _normalized_missing(
        row: dict[str, Any], known: dict[str, Any], trigger: ShadowDecisionTriggerV1,
    ) -> tuple[RiskMissingFieldV1, ...]:
        legacy = {
            "portfolio": (
                RiskMissingFieldV1.PORTFOLIO_VALUE,
                RiskMissingFieldV1.PORTFOLIO_START_VALUE,
                RiskMissingFieldV1.DAILY_REALIZED_PNL,
                RiskMissingFieldV1.DAILY_UNREALIZED_PNL,
                RiskMissingFieldV1.CURRENT_TOTAL_EXPOSURE,
            ),
            "quote": (RiskMissingFieldV1.QUOTE_OBSERVED_AT,),
            "slippage": (RiskMissingFieldV1.EXPECTED_SLIPPAGE_BPS,),
            "price_impact": (RiskMissingFieldV1.EXPECTED_PRICE_IMPACT_BPS,),
            "fee": (RiskMissingFieldV1.FEE_OR_GAS_ESTIMATE,),
        }
        missing: set[RiskMissingFieldV1] = set()
        for value in row.get("missing_fields", ()):
            if value in legacy:
                missing.update(legacy[value])
            else:
                missing.add(RiskMissingFieldV1(value))
        system = known.get("system")
        if not isinstance(system, dict) or "kill_switch_enabled" not in system:
            missing.add(RiskMissingFieldV1.KILL_SWITCH_ENABLED)
        portfolio = known.get("portfolio")
        for field in (
            RiskMissingFieldV1.PORTFOLIO_VALUE,
            RiskMissingFieldV1.PORTFOLIO_START_VALUE,
            RiskMissingFieldV1.DAILY_REALIZED_PNL,
            RiskMissingFieldV1.DAILY_UNREALIZED_PNL,
            RiskMissingFieldV1.CURRENT_TOTAL_EXPOSURE,
        ):
            if not isinstance(portfolio, dict) or field.value not in portfolio:
                missing.add(field)
        position = known.get("position")
        for field in (
            RiskMissingFieldV1.REQUESTED_EXPOSURE,
            RiskMissingFieldV1.CURRENT_TOKEN_EXPOSURE,
            RiskMissingFieldV1.POSITION_EXISTS,
        ):
            if not isinstance(position, dict) or position.get(field.value) is None:
                missing.add(field)
        if not isinstance(position, dict) or position.get("position_exists") is None:
            missing.add(RiskMissingFieldV1.COOLDOWN_INPUTS)
        market = known.get("market")
        for field, key in (
            (RiskMissingFieldV1.LIQUIDITY, "liquidity"),
            (RiskMissingFieldV1.QUOTE_OBSERVED_AT, "quote_observed_at_utc"),
            (RiskMissingFieldV1.EXPECTED_SLIPPAGE_BPS, "expected_slippage_bps"),
            (RiskMissingFieldV1.EXPECTED_PRICE_IMPACT_BPS,
             "expected_price_impact_bps"),
            (RiskMissingFieldV1.MARKET_SNAPSHOT_FRESHNESS,
             "market_observed_at_utc"),
            (RiskMissingFieldV1.LIQUIDITY_SNAPSHOT_FRESHNESS,
             "liquidity_observed_at_utc"),
        ):
            if not isinstance(market, dict) or market.get(key) is None:
                missing.add(field)
        fee_not_applicable = (
            isinstance(market, dict)
            and market.get("fee_kind") == "NOT_APPLICABLE"
            and trigger.chain != "solana"
        )
        if not fee_not_applicable and (
            not isinstance(market, dict) or market.get("fee_cost") is None
        ):
            missing.add(RiskMissingFieldV1.FEE_OR_GAS_ESTIMATE)
        return tuple(sorted(missing, key=lambda value: value.value))

    @staticmethod
    def _incomplete_contexts(
        row: dict[str, Any], trigger: ShadowDecisionTriggerV1,
        source_version: str,
    ) -> ShadowDecisionRiskContextsV1:
        known = row.get("known_fields", {})
        if not isinstance(known, dict):
            raise ValueError("incomplete known_fields must be an object")
        system_payload = known.get("system")
        system = None
        if isinstance(system_payload, dict) and "kill_switch_enabled" in system_payload:
            system = SystemRiskContextV1(
                system_payload["kill_switch_enabled"],
                system_payload.get("execution_enabled", False),
            )
        portfolio_payload = known.get("portfolio")
        portfolio = (
            None if portfolio_payload is None
            else PortfolioRiskContextV1.from_dict(portfolio_payload)
        )
        market_payload = known.get("market")
        market = (
            None if market_payload is None
            else MarketRiskContextV1.from_dict(market_payload)
        )
        position_payload = known.get("position")
        position = None
        if isinstance(position_payload, dict) and all(
            position_payload.get(key) is not None for key in (
                "requested_exposure", "current_token_exposure", "position_exists",
            )
        ):
            position = PositionRiskContextV1.from_dict(position_payload)
        return ShadowDecisionRiskContextsV1(
            system, portfolio, market, position, RiskContextStatusV1.INCOMPLETE,
            _JsonRiskContextProviderV1._normalized_missing(row, known, trigger),
            row["context_id"], row["available_at_utc"],
            row.get("source_version", source_version), known,
        )

    def __call__(self, trigger: ShadowDecisionTriggerV1) -> ShadowDecisionRiskContextsV1:
        try:
            payload = self._load_payload(trigger)
        except (OSError, sqlite3.DatabaseError, TypeError, ValueError) as exc:
            raise ShadowDecisionRuntimeErrorV1(
                ShadowDecisionFailureCodeV1.INVALID_SOURCE,
            ) from exc
        source_version = "m3m3-shadow-decision-risk-contexts/v1"
        if payload.get("schema_version") != source_version:
            raise ShadowDecisionRuntimeErrorV1(
                ShadowDecisionFailureCodeV1.INVALID_SOURCE,
            )
        complete = payload.get("records", ())
        incomplete = payload.get("incomplete_records", ())
        if not isinstance(complete, list) or not isinstance(incomplete, list):
            raise ShadowDecisionRuntimeErrorV1(
                ShadowDecisionFailureCodeV1.INVALID_SOURCE,
            )
        exact = [
            row for row in (*complete, *incomplete)
            if isinstance(row, dict) and row.get("trigger_id") == trigger.trigger_id
        ]
        if any(not self._identity_matches(row, trigger) for row in exact):
            raise ShadowDecisionRuntimeErrorV1(
                ShadowDecisionFailureCodeV1.IDENTITY_MISMATCH,
            )
        def eligible(rows: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
            return [
                row for row in rows
                if row.get("trigger_id") == trigger.trigger_id
                and self._identity_matches(row, trigger)
                and parse_utc(row["available_at_utc"]) <= parse_utc(
                    trigger.evaluated_at_utc
                )
            ]
        try:
            complete_candidates = eligible(complete)
            incomplete_candidates = eligible(incomplete)
        except (KeyError, TypeError, ValueError) as exc:
            raise ShadowDecisionRuntimeErrorV1(
                ShadowDecisionFailureCodeV1.INVALID_SOURCE,
            ) from exc
        if complete_candidates:
            row = max(complete_candidates, key=lambda item: (
                canonical_utc(item["available_at_utc"]), item.get("context_id", ""),
            ))
            try:
                return ShadowDecisionRiskContextsV1(
                    SystemRiskContextV1.from_dict(row["system"]),
                    PortfolioRiskContextV1.from_dict(row["portfolio"]),
                    MarketRiskContextV1.from_dict(row["market"]),
                    PositionRiskContextV1.from_dict(row["position"]),
                )
            except (KeyError, TypeError, ValueError) as exc:
                raise ShadowDecisionRuntimeErrorV1(
                    ShadowDecisionFailureCodeV1.INVALID_SOURCE,
                ) from exc
        if incomplete_candidates:
            row = max(incomplete_candidates, key=lambda item: (
                canonical_utc(item["available_at_utc"]), item.get("context_id", ""),
            ))
            try:
                return self._incomplete_contexts(row, trigger, source_version)
            except ShadowDecisionRuntimeSafetyErrorV1:
                raise
            except (KeyError, TypeError, ValueError) as exc:
                raise ShadowDecisionRuntimeErrorV1(
                    ShadowDecisionFailureCodeV1.INVALID_SOURCE,
                ) from exc
        if not complete_candidates and not incomplete_candidates:
            raise ShadowDecisionRuntimeErrorV1(
                ShadowDecisionFailureCodeV1.MISSING_SOURCE, transient=True,
            )
        raise AssertionError("unreachable risk context resolution")


class _JsonlTriggerSourceV1:
    def __init__(self, path: str | Path):
        self.path = Path(path).resolve()
        self.durable_state = self.path.parent / "bridge-state.sqlite3"

    def verify_signal_members(self, dispositions: tuple[SignalReplayDispositionV1, ...]) -> None:
        """Bind a rolling replay segment to indexed durable intake membership."""
        ids = {row.trigger.trigger_id: row for row in dispositions}
        with closing(sqlite3.connect(self.durable_state.as_uri() + "?mode=ro", uri=True)) as connection:
            connection.execute("BEGIN")
            for chunk in bounded_chunks_v1(tuple(ids)):
                rows = connection.execute(
                    f"""SELECT t.trigger_id,t.trigger_json,c.generation
                        FROM decision_intake_trigger_v1 t
                        JOIN decision_intake_publication_closed_trigger_v1 c USING(trigger_id)
                        WHERE t.trigger_id IN ({placeholders_v1(len(chunk))})""",
                    chunk,
                ).fetchall()
                if len(rows) != len(chunk) or any(
                    json.loads(payload) != ids[trigger_id].trigger.to_dict()
                    or not 0 < generation <= ids[trigger_id].frontier_generation
                    for trigger_id, payload, generation in rows
                ):
                    raise ShadowDecisionRuntimeSafetyErrorV1("REPLAY_SIGNAL_INTAKE_MEMBERSHIP_MISMATCH")

    def read_consistent_snapshot(
        self, *, should_yield=None, durable_admission_order: bool = False,
    ) -> DecisionTriggerSourceSnapshotV1 | None:
        # SQLite is the bridge source of truth.  Query-only reads avoid sharing
        # a replaceable JSONL handle with the publisher on Windows.  The JSONL
        # path remains a compatibility fallback for standalone callers.  The
        # explicit transaction is essential: the frontier and its members must
        # be observed from one SQLite snapshot while intake may publish again.
        if self.durable_state.is_file():
            connection = sqlite3.connect(
                f"file:{self.durable_state.as_posix()}?mode=ro", uri=True,
                timeout=30, isolation_level=None,
            )
            connection.row_factory = sqlite3.Row
            if should_yield is not None:
                connection.set_progress_handler(should_yield, 1024)
            try:
                connection.execute("PRAGMA query_only=ON")
                connection.execute("BEGIN")
                frontier = None
                frontier_schema = connection.execute(
                    """SELECT 1 FROM sqlite_master
                       WHERE type='table'
                         AND name='decision_intake_publication_frontier_v1'"""
                ).fetchone()
                frontier_row = None if frontier_schema is None else connection.execute(
                    """SELECT * FROM decision_intake_publication_frontier_v1
                       WHERE singleton=1"""
                ).fetchone()
                membership_schema = connection.execute(
                    """SELECT 1 FROM sqlite_master
                       WHERE type='table'
                         AND name='decision_intake_publication_closed_trigger_v1'"""
                ).fetchone()
                if frontier_row is not None and membership_schema is not None:
                    trigger_ids = tuple(row[0] for row in connection.execute(
                        """SELECT trigger_id
                           FROM decision_intake_publication_closed_trigger_v1
                           ORDER BY trigger_id"""
                    ))
                    frontier = {
                        **dict(frontier_row), "trigger_ids": trigger_ids,
                        "frontier_state": "PUBLISHED", "final_frozen": False,
                    }
                rows = self._read_intake_arrivals(connection) if durable_admission_order else connection.execute(
                    """SELECT trigger_json FROM decision_intake_trigger_v1
                       ORDER BY evaluated_at_utc,durable_order,trigger_id"""
                ).fetchall()
                connection.execute("COMMIT")
            except sqlite3.DatabaseError as exc:
                connection.set_progress_handler(None, 0)
                if connection.in_transaction:
                    connection.execute("ROLLBACK")
                if should_yield is not None and getattr(exc, "sqlite_errorcode", None) == sqlite3.SQLITE_INTERRUPT:
                    return None
                raise ShadowDecisionRuntimeErrorV1(
                    ShadowDecisionFailureCodeV1.INVALID_SOURCE,
                ) from exc
            finally:
                connection.close()
            triggers = []
            for index, row in enumerate(rows):
                if should_yield is not None and index % 128 == 0 and should_yield():
                    return None
                triggers.append(ShadowDecisionTriggerV1.from_dict(json.loads(row[0])))
            return DecisionTriggerSourceSnapshotV1(tuple(triggers), frontier)
        if not self.path.exists():
            return DecisionTriggerSourceSnapshotV1((), None)
        rows = []
        for line in self.path.read_text(encoding="utf-8").splitlines():
            if should_yield is not None and should_yield():
                return None
            if line.strip():
                rows.append(ShadowDecisionTriggerV1.from_dict(json.loads(line)))
        if durable_admission_order:
            return DecisionTriggerSourceSnapshotV1(tuple(rows), None)
        return DecisionTriggerSourceSnapshotV1(
            tuple(sorted(rows, key=lambda trigger: (
                trigger.evaluated_at_utc, trigger.durable_order,
                trigger.trigger_kind.value, trigger.trigger_id,
            ))),
            None,
        )

    @staticmethod
    def _read_intake_arrivals(connection: sqlite3.Connection) -> list:
        return connection.execute(
            "SELECT trigger_json FROM decision_intake_trigger_v1 ORDER BY rowid"
        ).fetchall()

    def __call__(self) -> tuple[ShadowDecisionTriggerV1, ...]:
        return self.read_consistent_snapshot().triggers

    def publication_frontier(self) -> dict[str, Any] | None:
        """Read the bridge's exact closed prefix; JSONL alone cannot prove one."""
        return self.read_consistent_snapshot().frontier


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="shadow-decision-runtime")
    parser.add_argument("--shadow", action="store_true", required=True)
    parser.add_argument("--execution-disabled", action="store_true", required=True)
    parser.add_argument("--shadow-root", type=Path, required=True)
    parser.add_argument("--history-db", type=Path, required=True)
    parser.add_argument("--trigger-jsonl", type=Path, required=True)
    parser.add_argument("--risk-context-json", type=Path, required=True)
    bounds = parser.add_mutually_exclusive_group(required=True)
    bounds.add_argument("--duration", type=float)
    bounds.add_argument("--max-cycles", type=int)
    parser.add_argument("--cycle-interval", type=float, default=1.0)
    parser.add_argument("--max-pending-global", type=int, default=1_000)
    parser.add_argument("--max-pending-per-token", type=int, default=25)
    parser.add_argument("--max-retries", type=int, default=3)
    parser.add_argument("--max-evaluations-per-cycle", type=int, default=50)
    parser.add_argument("--final-frontier", type=Path)
    parser.add_argument("--orchestrated-stop-file", type=Path)
    parser.add_argument("--drain-timeout", type=float, default=300.0)
    return parser


def main(argv: list[str] | None = None) -> int:
    arguments = _build_parser().parse_args(argv)
    if not arguments.shadow or not arguments.execution_disabled:
        raise ShadowDecisionRuntimeSafetyErrorV1(
            "CLI requires --shadow --execution-disabled"
        )
    runtime_policy = ShadowDecisionRuntimePolicyV1(
        max_pending_global=arguments.max_pending_global,
        max_pending_per_token=arguments.max_pending_per_token,
        max_retries=arguments.max_retries,
        max_evaluations_per_cycle=arguments.max_evaluations_per_cycle,
    )
    with SignalSourceHistoryReaderV1(arguments.history_db) as history:
        config = ShadowDecisionRuntimeConfigV1(
            SignalMaterializationRepositoriesV1(history=history),
            _JsonRiskContextProviderV1(arguments.risk_context_json),
            runtime_policy=runtime_policy,
        )
        with ShadowDecisionRuntimeV1(
            root=arguments.shadow_root, config=config,
            trigger_source=_JsonlTriggerSourceV1(arguments.trigger_jsonl),
        ) as runtime:
            runtime.run(
                duration_seconds=arguments.duration,
                max_cycles=arguments.max_cycles,
                cycle_interval_seconds=arguments.cycle_interval,
                final_frontier_path=arguments.final_frontier,
                orchestrated_stop_file=arguments.orchestrated_stop_file,
                drain_timeout_seconds=arguments.drain_timeout,
            )
    return 0


__all__ = [
    "EXECUTION_ENABLED", "SHADOW_ONLY", "ShadowDecisionRiskContextsV1",
    "ShadowDecisionReplaySnapshotV1",
    "ShadowDecisionRuntimeConfigV1", "ShadowDecisionRuntimePathsV1",
    "ShadowDecisionRuntimeV1", "assert_no_forbidden_execution_capability_v1",
    "assert_runtime_import_surface_safe_v1", "build_shadow_decision_replay_snapshot_v1", "replay_shadow_decision_runtime_v1",
    "snapshot_shadow_decision_runtime_for_replay_v1",
    "validate_decision_runtime_root_v1",
]


if __name__ == "__main__":
    raise SystemExit(main())
