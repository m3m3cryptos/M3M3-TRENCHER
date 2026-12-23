"""Exact durable frontier and convergence checks for prospective shutdown.

The module is deliberately read-only with respect to the intake, runtime and
ledger SQLite stores.  Its only writes are immutable coordination reports.
"""
from __future__ import annotations

from dataclasses import dataclass
import json
import os
from pathlib import Path
import sqlite3
from typing import Any, Mapping

from m3m3.decision.shadow_decision_ledger_contract_v1 import (
    ShadowDecisionLedgerVerificationStatusV1,
)
from m3m3.decision.signal_contract_v1 import canonical_digest, canonical_utc
from m3m3.storage.shadow_decision_ledger_v1 import ShadowDecisionLedgerReaderV1
from m3m3.core.atomic_replace_v1 import replace_with_retry


FINAL_TRIGGER_FRONTIER_SCHEMA_V1 = "m3m3-final-trigger-frontier/v1"
DECISION_CONVERGENCE_SCHEMA_V1 = "m3m3-decision-final-convergence/v1"
FINAL_REPLAY_REPORT_SCHEMA_V1 = "m3m3-shadow-decision-runtime-replay/v1"


class ProspectiveDecisionDrainErrorV1(RuntimeError):
    """Raised when the final decision frontier cannot be proven exact."""


def _atomic_json(path: Path, value: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    temporary.unlink(missing_ok=True)
    try:
        temporary.write_text(
            json.dumps(value, sort_keys=True, indent=2, allow_nan=False) + "\n",
            encoding="utf-8",
        )
        replace_with_retry(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def _connect_read_only(path: Path) -> sqlite3.Connection:
    if not path.is_file():
        raise ProspectiveDecisionDrainErrorV1(f"durable store missing: {path}")
    connection = sqlite3.connect(
        f"file:{path.resolve().as_posix()}?mode=ro", uri=True, timeout=30.0,
    )
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA query_only=ON")
    connection.execute("PRAGMA busy_timeout=30000")
    return connection


def _identity_digest(values: tuple[str, ...]) -> str:
    return canonical_digest({"identities": tuple(sorted(values))})


@dataclass(frozen=True)
class ProspectiveDecisionDrainContractV1:
    run_id: str
    intake_state_db: Path
    runtime_state_db: Path
    ledger_db: Path
    frontier_path: Path
    convergence_report_path: Path
    replay_report_path: Path

    def __post_init__(self) -> None:
        if not self.run_id:
            raise ValueError("run_id is required")
        for name in (
            "intake_state_db", "runtime_state_db", "ledger_db",
            "frontier_path", "convergence_report_path", "replay_report_path",
        ):
            object.__setattr__(self, name, Path(getattr(self, name)).resolve())


@dataclass(frozen=True)
class FinalTriggerFrontierV1:
    run_id: str
    durable_trigger_count: int
    max_evaluated_at_utc: str | None
    max_durable_order: int | None
    max_trigger_id: str | None
    identity_digest: str
    producer_closed_at_utc: str
    max_trigger_kind: str | None = None
    trigger_ids: tuple[str, ...] = ()
    frontier_state: str = "FINAL_FROZEN"

    def __post_init__(self) -> None:
        if not self.run_id or self.durable_trigger_count < 0:
            raise ValueError("invalid final trigger frontier identity")
        object.__setattr__(
            self, "producer_closed_at_utc", canonical_utc(self.producer_closed_at_utc),
        )
        object.__setattr__(self, "trigger_ids", tuple(sorted(self.trigger_ids)))
        if self.frontier_state != "FINAL_FROZEN":
            raise ValueError("final trigger frontier must be explicitly frozen")
        position = (
            self.max_evaluated_at_utc, self.max_durable_order,
            self.max_trigger_kind, self.max_trigger_id,
        )
        if self.durable_trigger_count == 0:
            if position != (None, None, None, None):
                raise ValueError("empty frontier cannot have a maximum position")
        else:
            # max_trigger_kind was absent from legacy v1 reports.  Newly frozen
            # frontiers always carry it; readers retain compatibility only.
            if any(value is None for value in (
                self.max_evaluated_at_utc, self.max_durable_order,
                self.max_trigger_id,
            )):
                raise ValueError("non-empty frontier requires a maximum position")
            object.__setattr__(
                self, "max_evaluated_at_utc", canonical_utc(
                    str(self.max_evaluated_at_utc)
                ),
            )
        if not self.identity_digest:
            raise ValueError("frontier identity digest is required")
        if self.trigger_ids:
            if len(self.trigger_ids) != self.durable_trigger_count:
                raise ValueError("frontier member count mismatch")
            if len(set(self.trigger_ids)) != len(self.trigger_ids):
                raise ValueError("frontier members must be unique")
            if _identity_digest(self.trigger_ids) != self.identity_digest:
                raise ValueError("frontier member identity digest mismatch")

    @property
    def max_position(self) -> tuple[str, int, str] | None:
        if self.max_trigger_id is None:
            return None
        return (
            str(self.max_evaluated_at_utc), int(self.max_durable_order),
            self.max_trigger_id,
        )

    @property
    def max_chronology_key(self) -> tuple[str, int, str | None, str] | None:
        if self.max_trigger_id is None:
            return None
        return (
            str(self.max_evaluated_at_utc), int(self.max_durable_order),
            self.max_trigger_kind, self.max_trigger_id,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": FINAL_TRIGGER_FRONTIER_SCHEMA_V1,
            "run_id": self.run_id,
            "frontier_state": self.frontier_state,
            "durable_trigger_count": self.durable_trigger_count,
            "max_position": None if self.max_position is None else {
                "evaluated_at_utc": self.max_position[0],
                "durable_order": self.max_position[1],
                "trigger_kind": self.max_trigger_kind,
                "trigger_id": self.max_position[2],
            },
            "identity_digest": self.identity_digest,
            "trigger_ids": list(self.trigger_ids),
            "producer_closed_at_utc": self.producer_closed_at_utc,
        }

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> "FinalTriggerFrontierV1":
        if value.get("schema_version") != FINAL_TRIGGER_FRONTIER_SCHEMA_V1:
            raise ValueError("invalid final trigger frontier schema")
        position = value.get("max_position")
        if position is not None and not isinstance(position, Mapping):
            raise ValueError("invalid final trigger frontier position")
        return cls(
            run_id=str(value["run_id"]),
            durable_trigger_count=int(value["durable_trigger_count"]),
            max_evaluated_at_utc=(
                None if position is None else str(position["evaluated_at_utc"])
            ),
            max_durable_order=(
                None if position is None else int(position["durable_order"])
            ),
            max_trigger_id=(
                None if position is None else str(position["trigger_id"])
            ),
            identity_digest=str(value["identity_digest"]),
            producer_closed_at_utc=str(value["producer_closed_at_utc"]),
            max_trigger_kind=(
                None if position is None or position.get("trigger_kind") is None
                else str(position["trigger_kind"])
            ),
            trigger_ids=tuple(str(item) for item in value.get("trigger_ids", ())),
            frontier_state=str(value["frontier_state"]),
        )


def _intake_rows(path: Path) -> tuple[tuple[str, str, int, str | None], ...]:
    connection = _connect_read_only(path)
    try:
        columns = {
            str(row[1]) for row in connection.execute(
                "PRAGMA table_info(decision_intake_trigger_v1)"
            )
        }
        rows = connection.execute(
            """SELECT trigger_id,evaluated_at_utc,durable_order"""
            + (",trigger_json" if "trigger_json" in columns else "")
            + """ FROM decision_intake_trigger_v1
                  ORDER BY evaluated_at_utc,durable_order,trigger_id"""
        ).fetchall()
    except sqlite3.DatabaseError as exc:
        raise ProspectiveDecisionDrainErrorV1(
            f"cannot read durable intake frontier: {exc}"
        ) from exc
    finally:
        connection.close()
    result = []
    for row in rows:
        if "trigger_json" not in columns:
            result.append((str(row[0]), canonical_utc(row[1]), int(row[2]), None))
            continue
        try:
            trigger_kind = str(json.loads(row[3])["trigger_kind"])
        except (KeyError, TypeError, ValueError, json.JSONDecodeError) as exc:
            raise ProspectiveDecisionDrainErrorV1(
                f"invalid durable trigger payload: {row[0]}"
            ) from exc
        result.append((str(row[0]), canonical_utc(row[1]), int(row[2]), trigger_kind))
    return tuple(result)


def build_final_trigger_frontier_v1(
    *, run_id: str, intake_state_db: str | Path,
    producer_closed_at_utc: str,
) -> FinalTriggerFrontierV1:
    rows = _intake_rows(Path(intake_state_db).resolve())
    identities = tuple(row[0] for row in rows)
    if len(set(identities)) != len(identities):
        raise ProspectiveDecisionDrainErrorV1("durable trigger identities are not unique")
    maximum = max(
        ((row[1], row[2], row[3] or "", row[0]) for row in rows), default=None,
    )
    return FinalTriggerFrontierV1(
        run_id=run_id,
        durable_trigger_count=len(rows),
        max_evaluated_at_utc=None if maximum is None else maximum[0],
        max_durable_order=None if maximum is None else maximum[1],
        max_trigger_id=None if maximum is None else maximum[3],
        identity_digest=_identity_digest(identities),
        producer_closed_at_utc=producer_closed_at_utc,
        max_trigger_kind=(
            None if maximum is None or not maximum[2] else maximum[2]
        ),
        trigger_ids=tuple(sorted(identities)),
    )


def freeze_final_trigger_frontier_v1(
    contract: ProspectiveDecisionDrainContractV1, *, producer_closed_at_utc: str,
) -> FinalTriggerFrontierV1:
    candidate = build_final_trigger_frontier_v1(
        run_id=contract.run_id, intake_state_db=contract.intake_state_db,
        producer_closed_at_utc=producer_closed_at_utc,
    )
    if contract.frontier_path.is_file():
        existing = FinalTriggerFrontierV1.from_dict(json.loads(
            contract.frontier_path.read_text(encoding="utf-8")
        ))
        if (
            existing.run_id != candidate.run_id
            or existing.durable_trigger_count != candidate.durable_trigger_count
            or existing.max_chronology_key != candidate.max_chronology_key
            or existing.identity_digest != candidate.identity_digest
            or existing.trigger_ids != candidate.trigger_ids
            or existing.frontier_state != candidate.frontier_state
        ):
            raise ProspectiveDecisionDrainErrorV1(
                "frozen trigger frontier changed after producer closure"
            )
        return existing
    _atomic_json(contract.frontier_path, candidate.to_dict())
    return candidate


def read_final_trigger_frontier_v1(
    path: str | Path,
) -> FinalTriggerFrontierV1:
    value = Path(path)
    if not value.is_file():
        raise ProspectiveDecisionDrainErrorV1("final trigger frontier is not frozen")
    try:
        return FinalTriggerFrontierV1.from_dict(json.loads(
            value.read_text(encoding="utf-8")
        ))
    except (OSError, KeyError, TypeError, ValueError, json.JSONDecodeError) as exc:
        raise ProspectiveDecisionDrainErrorV1(
            "final trigger frontier is invalid"
        ) from exc


@dataclass(frozen=True)
class DecisionConvergenceV1:
    run_id: str
    durable_trigger_count: int
    consumed_trigger_count: int
    ledger_entry_count: int
    durable_identity_digest: str
    consumed_identity_digest: str
    runtime_evaluation_digest: str
    ledger_evaluation_digest: str
    pending: int
    oldest_unconsumed: dict[str, Any] | None
    ledger_verification: str
    replay_status: str
    converged: bool
    reasons: tuple[str, ...]
    failed: int = 0
    ledger_pending: int = 0
    broken_links: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": DECISION_CONVERGENCE_SCHEMA_V1,
            "run_id": self.run_id,
            "durable_trigger_count": self.durable_trigger_count,
            "runtime_consumed_count": self.consumed_trigger_count,
            "ledger_entry_count": self.ledger_entry_count,
            "durable_identity_digest": self.durable_identity_digest,
            "runtime_trigger_identity_digest": self.consumed_identity_digest,
            "runtime_evaluation_identity_digest": self.runtime_evaluation_digest,
            "ledger_evaluation_identity_digest": self.ledger_evaluation_digest,
            "pending": self.pending,
            "failed": self.failed,
            "ledger_pending": self.ledger_pending,
            "broken_links": self.broken_links,
            "oldest_unconsumed": self.oldest_unconsumed,
            "ledger_verification": self.ledger_verification,
            "replay_status": self.replay_status,
            "converged": self.converged,
            "reasons": list(self.reasons),
        }


def _runtime_rows(
    path: Path,
) -> tuple[
    tuple[str, ...], tuple[tuple[str, str, str, str | None], ...],
    dict[str, Any] | None, bool,
]:
    connection = _connect_read_only(path)
    try:
        triggers = tuple(str(row[0]) for row in connection.execute(
            "SELECT trigger_id FROM shadow_decision_trigger_v1 ORDER BY trigger_id"
        ))
        items = tuple(
            (str(row[0]), str(row[1]), str(row[2]), row[3])
            for row in connection.execute(
                """SELECT trigger_id,evaluation_id,state,ledger_entry_id
                   FROM shadow_decision_runtime_item_v1
                   ORDER BY trigger_id,evaluation_id"""
            )
        )
        frontier_supported = connection.execute(
            """SELECT 1 FROM sqlite_master WHERE type='table'
               AND name='shadow_decision_publication_frontier_v1'"""
        ).fetchone() is not None
        frontier_row = None if not frontier_supported else connection.execute(
            "SELECT * FROM shadow_decision_publication_frontier_v1 WHERE singleton=1"
        ).fetchone()
        runtime_frontier = None
        if frontier_row is not None:
            runtime_frontier = {
                **dict(frontier_row),
                "trigger_ids": tuple(str(row[0]) for row in connection.execute(
                    """SELECT trigger_id
                       FROM shadow_decision_publication_closed_trigger_v1
                       ORDER BY trigger_id"""
                )),
            }
    except sqlite3.DatabaseError as exc:
        raise ProspectiveDecisionDrainErrorV1(
            f"cannot read decision runtime state: {exc}"
        ) from exc
    finally:
        connection.close()
    return triggers, items, runtime_frontier, frontier_supported


def inspect_decision_convergence_v1(
    contract: ProspectiveDecisionDrainContractV1, *, require_replay: bool,
    persist: bool = False,
) -> DecisionConvergenceV1:
    frontier = read_final_trigger_frontier_v1(contract.frontier_path)
    if frontier.run_id != contract.run_id:
        raise ProspectiveDecisionDrainErrorV1("frontier run identity mismatch")
    durable_rows = _intake_rows(contract.intake_state_db)
    durable_ids = tuple(row[0] for row in durable_rows)
    consumed_ids, items, runtime_frontier, runtime_frontier_supported = _runtime_rows(
        contract.runtime_state_db
    )
    runtime_evaluations = tuple(row[1] for row in items)
    pending = sum(row[2] not in {"LEDGER_COMMITTED", "FAILED"} for row in items)
    failed = sum(row[2] == "FAILED" for row in items)
    ledger_pending = sum(row[2] == "LEDGER_PENDING" for row in items)
    broken_links = sum(
        row[2] == "LEDGER_COMMITTED" and row[3] is None for row in items
    )
    unconsumed = set(durable_ids).difference(consumed_ids)
    oldest = next((row for row in durable_rows if row[0] in unconsumed), None)
    oldest_unconsumed = None if oldest is None else {
        "trigger_id": oldest[0], "evaluated_at_utc": oldest[1],
        "durable_order": oldest[2],
    }

    with ShadowDecisionLedgerReaderV1(contract.ledger_db) as ledger:
        entries = ledger.entries()
        verification = ledger.verify()
    ledger_evaluations = tuple(entry.content.evaluation_id for entry in entries)
    ledger_entry_ids = {entry.ledger_entry_id for entry in entries}
    ledger_links = {
        entry.content.evaluation_id: entry.ledger_entry_id for entry in entries
    }
    committed_links = {
        row[1]: row[3] for row in items
        if row[2] == "LEDGER_COMMITTED" and row[3] is not None
    }
    linked_exactly = (
        len(committed_links) == len(items)
        and committed_links == ledger_links
        and set(committed_links.values()) == ledger_entry_ids
    )

    actual_frontier = build_final_trigger_frontier_v1(
        run_id=contract.run_id, intake_state_db=contract.intake_state_db,
        producer_closed_at_utc=frontier.producer_closed_at_utc,
    )
    replay_status = "NOT_REQUIRED"
    if require_replay:
        if not contract.replay_report_path.is_file():
            replay_status = "MISSING"
        else:
            try:
                replay = json.loads(contract.replay_report_path.read_text(
                    encoding="utf-8"
                ))
                replay_status = str(replay.get("status", "INVALID"))
                if replay.get("frontier_identity_digest") not in {
                    None, frontier.identity_digest,
                }:
                    replay_status = "FRONTIER_MISMATCH"
            except (OSError, TypeError, ValueError, json.JSONDecodeError):
                replay_status = "INVALID"

    durable_digest = _identity_digest(durable_ids)
    consumed_digest = _identity_digest(consumed_ids)
    runtime_evaluation_digest = _identity_digest(runtime_evaluations)
    ledger_evaluation_digest = _identity_digest(ledger_evaluations)
    reasons: list[str] = []
    if (
        actual_frontier.durable_trigger_count != frontier.durable_trigger_count
        or actual_frontier.max_chronology_key != frontier.max_chronology_key
        or actual_frontier.identity_digest != frontier.identity_digest
        or actual_frontier.trigger_ids != frontier.trigger_ids
    ):
        reasons.append("FROZEN_FRONTIER_CHANGED")
    if frontier.frontier_state != "FINAL_FROZEN":
        reasons.append("FRONTIER_NOT_FINAL_FROZEN")
    if runtime_frontier_supported and (
        runtime_frontier is None
        or int(runtime_frontier["durable_trigger_count"])
            != frontier.durable_trigger_count
        or str(runtime_frontier["identity_digest"]) != frontier.identity_digest
        or (
            frontier.trigger_ids
            and tuple(runtime_frontier["trigger_ids"]) != frontier.trigger_ids
        )
    ):
        reasons.append("RUNTIME_FRONTIER_NOT_CLOSED")
    if len(set(durable_ids)) != len(durable_ids):
        reasons.append("DURABLE_TRIGGER_DUPLICATE")
    if len(set(consumed_ids)) != len(consumed_ids):
        reasons.append("RUNTIME_TRIGGER_DUPLICATE")
    if set(durable_ids) != set(consumed_ids):
        reasons.append("TRIGGER_IDENTITY_MISMATCH")
    if len(set(runtime_evaluations)) != len(runtime_evaluations):
        reasons.append("RUNTIME_EVALUATION_DUPLICATE")
    if len(set(ledger_evaluations)) != len(ledger_evaluations):
        reasons.append("LEDGER_EVALUATION_DUPLICATE")
    if set(runtime_evaluations) != set(ledger_evaluations) or not linked_exactly:
        reasons.append("LEDGER_IDENTITY_MISMATCH")
    if not (
        len(durable_ids) == len(consumed_ids) == len(ledger_evaluations)
    ):
        reasons.append("COUNT_MISMATCH")
    if pending:
        reasons.append("RUNTIME_PENDING")
    if failed:
        reasons.append("RUNTIME_FAILED")
    if ledger_pending:
        reasons.append("LEDGER_PENDING")
    if broken_links:
        reasons.append("BROKEN_LEDGER_LINK")
    if oldest_unconsumed is not None:
        reasons.append("OLDEST_UNCONSUMED_PRESENT")
    if verification.status is not ShadowDecisionLedgerVerificationStatusV1.VALID:
        reasons.append("LEDGER_INVALID")
    if require_replay and replay_status != "MATCH":
        reasons.append("REPLAY_NOT_MATCH")
    result = DecisionConvergenceV1(
        run_id=contract.run_id,
        durable_trigger_count=len(durable_ids),
        consumed_trigger_count=len(consumed_ids),
        ledger_entry_count=len(ledger_evaluations),
        durable_identity_digest=durable_digest,
        consumed_identity_digest=consumed_digest,
        runtime_evaluation_digest=runtime_evaluation_digest,
        ledger_evaluation_digest=ledger_evaluation_digest,
        pending=pending,
        oldest_unconsumed=oldest_unconsumed,
        ledger_verification=verification.status.value,
        replay_status=replay_status,
        converged=not reasons,
        reasons=tuple(reasons),
        failed=failed, ledger_pending=ledger_pending,
        broken_links=broken_links,
    )
    if persist:
        _atomic_json(contract.convergence_report_path, result.to_dict())
    return result


def persist_final_replay_report_v1(
    contract: ProspectiveDecisionDrainContractV1,
    report: Mapping[str, Any],
) -> dict[str, Any]:
    payload = dict(report)
    if payload.get("schema_version") != FINAL_REPLAY_REPORT_SCHEMA_V1:
        raise ProspectiveDecisionDrainErrorV1("invalid final replay report schema")
    frontier = read_final_trigger_frontier_v1(contract.frontier_path)
    payload.update({
        "run_id": contract.run_id,
        "frontier_identity_digest": frontier.identity_digest,
    })
    _atomic_json(contract.replay_report_path, payload)
    return payload


__all__ = [
    "DECISION_CONVERGENCE_SCHEMA_V1", "FINAL_REPLAY_REPORT_SCHEMA_V1",
    "FINAL_TRIGGER_FRONTIER_SCHEMA_V1", "DecisionConvergenceV1",
    "FinalTriggerFrontierV1", "ProspectiveDecisionDrainContractV1",
    "ProspectiveDecisionDrainErrorV1", "build_final_trigger_frontier_v1",
    "freeze_final_trigger_frontier_v1", "inspect_decision_convergence_v1",
    "persist_final_replay_report_v1", "read_final_trigger_frontier_v1",
]
