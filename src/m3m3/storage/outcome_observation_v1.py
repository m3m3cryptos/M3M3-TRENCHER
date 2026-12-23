"""Append-only SQLite store and durable scheduler for outcome observation V1."""
from __future__ import annotations

from dataclasses import dataclass
import json
from pathlib import Path
import sqlite3
from typing import Any

from m3m3.decision.outcome_observation_contract_v1 import (
    OUTCOME_OBSERVATION_SCHEMA_V1,
    OutcomeObservationContradictionCodeV1,
    OutcomeObservationContradictionV1,
    OutcomeObservationPolicyV1,
    OutcomeObservationStatusV1,
    OutcomeObservationV1,
    OutcomeSchedulerStateV1,
)
from m3m3.decision.signal_contract_v1 import canonical_digest, canonical_utc


OUTCOME_STORE_SCHEMA_V1 = "m3m3-outcome-observation-store/v1"
OUTCOME_TASK_SCHEMA_V1 = "m3m3-outcome-observation-task/v1"
# Rows fully decoded and hash-checked by the bounded start-up consistency check.
BOUNDED_CONSISTENCY_TAIL_V1 = 256


class OutcomeObservationCrashInjectionV1(RuntimeError):
    """Test-only interruption at an explicit transactional checkpoint."""


SCHEMA_SQL = f"""
CREATE TABLE IF NOT EXISTS outcome_observation_v1 (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    observation_id TEXT NOT NULL UNIQUE,
    ledger_entry_id TEXT NOT NULL,
    evaluation_id TEXT NOT NULL,
    chain TEXT NOT NULL,
    network TEXT NOT NULL,
    token_address TEXT NOT NULL,
    horizon_seconds INTEGER NOT NULL,
    decision TEXT NOT NULL,
    risk_decision TEXT NOT NULL,
    status TEXT NOT NULL,
    reference_evidence_id TEXT,
    target_evidence_id TEXT,
    evaluation_boundary_utc TEXT NOT NULL,
    recorded_at_utc TEXT NOT NULL,
    observation_hash TEXT NOT NULL,
    content_json TEXT NOT NULL,
    schema_version TEXT NOT NULL CHECK(schema_version='{OUTCOME_OBSERVATION_SCHEMA_V1}')
);
CREATE INDEX IF NOT EXISTS outcome_by_ledger
    ON outcome_observation_v1(ledger_entry_id,horizon_seconds,sequence);
CREATE INDEX IF NOT EXISTS outcome_by_evaluation
    ON outcome_observation_v1(evaluation_id,horizon_seconds,sequence);
CREATE INDEX IF NOT EXISTS outcome_by_token
    ON outcome_observation_v1(chain,network,token_address,horizon_seconds,sequence);
CREATE INDEX IF NOT EXISTS outcome_by_horizon
    ON outcome_observation_v1(horizon_seconds,status,sequence);
CREATE INDEX IF NOT EXISTS outcome_by_decision
    ON outcome_observation_v1(decision,status,sequence);
CREATE INDEX IF NOT EXISTS outcome_by_risk_decision
    ON outcome_observation_v1(risk_decision,status,sequence);
CREATE INDEX IF NOT EXISTS outcome_recorded_at
    ON outcome_observation_v1(recorded_at_utc);
CREATE TRIGGER IF NOT EXISTS outcome_observation_no_update
    BEFORE UPDATE ON outcome_observation_v1 BEGIN
    SELECT RAISE(ABORT, 'outcome observations are append-only'); END;
CREATE TRIGGER IF NOT EXISTS outcome_observation_no_delete
    BEFORE DELETE ON outcome_observation_v1 BEGIN
    SELECT RAISE(ABORT, 'outcome observations are append-only'); END;

CREATE TABLE IF NOT EXISTS outcome_observation_task_v1 (
    task_id TEXT PRIMARY KEY,
    ledger_entry_id TEXT NOT NULL,
    evaluation_id TEXT NOT NULL,
    chain TEXT NOT NULL,
    network TEXT NOT NULL,
    token_address TEXT NOT NULL,
    horizon_seconds INTEGER NOT NULL,
    target_at_utc TEXT NOT NULL,
    policy_digest TEXT NOT NULL,
    state TEXT NOT NULL,
    attempt_count INTEGER NOT NULL DEFAULT 0,
    last_observation_id TEXT,
    last_error_code TEXT,
    created_at_utc TEXT NOT NULL,
    updated_at_utc TEXT NOT NULL,
    schema_version TEXT NOT NULL,
    UNIQUE(ledger_entry_id,horizon_seconds,policy_digest)
);
CREATE INDEX IF NOT EXISTS outcome_task_ready
    ON outcome_observation_task_v1(state,target_at_utc,token_address,task_id);
CREATE INDEX IF NOT EXISTS outcome_task_token
    ON outcome_observation_task_v1(chain,network,token_address,state,target_at_utc);

CREATE TABLE IF NOT EXISTS outcome_observation_meta_v1 (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    cycle INTEGER NOT NULL,
    last_scheduled_token TEXT,
    schema_version TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS outcome_observation_telemetry_v1 (
    cycle INTEGER PRIMARY KEY,
    recorded_at_utc TEXT NOT NULL,
    payload_json TEXT NOT NULL
);
"""


@dataclass(frozen=True)
class OutcomeObservationTaskV1:
    task_id: str
    ledger_entry_id: str
    evaluation_id: str
    chain: str
    network: str
    token_address: str
    horizon_seconds: int
    target_at_utc: str
    policy_digest: str
    state: OutcomeSchedulerStateV1
    attempt_count: int
    last_observation_id: str | None
    last_error_code: str | None
    created_at_utc: str
    updated_at_utc: str


def outcome_task_id_v1(
    ledger_entry_id: str, horizon_seconds: int, policy_digest: str,
) -> str:
    return canonical_digest({
        "schema_version": OUTCOME_TASK_SCHEMA_V1,
        "ledger_entry_id": ledger_entry_id,
        "horizon_seconds": horizon_seconds,
        "policy_digest": policy_digest,
    })


def _observation_json(value: OutcomeObservationV1) -> str:
    return json.dumps(
        value.to_dict(), sort_keys=True, separators=(",", ":"),
        ensure_ascii=True, allow_nan=False,
    )


class OutcomeObservationStoreV1:
    """Owns append-only observations and mutable scheduling metadata.

    Scheduler updates never mutate an observation row.  The observation insert
    and corresponding terminal scheduler state are committed atomically.
    """

    def __init__(self, path: str | Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._connection = sqlite3.connect(
            self.path, timeout=30.0, isolation_level=None,
        )
        self._connection.row_factory = sqlite3.Row
        self._connection.execute("PRAGMA busy_timeout=30000")
        self._connection.execute("PRAGMA journal_mode=WAL")
        self._connection.execute("PRAGMA synchronous=FULL")
        self._connection.executescript(SCHEMA_SQL)
        self._connection.execute(
            """INSERT OR IGNORE INTO outcome_observation_meta_v1(
                   singleton,cycle,last_scheduled_token,schema_version
               ) VALUES(1,0,NULL,?)""",
            (OUTCOME_STORE_SCHEMA_V1,),
        )

    @staticmethod
    def _observation(row: sqlite3.Row) -> OutcomeObservationV1:
        value = OutcomeObservationV1.from_dict(json.loads(row["content_json"]))
        if (
            value.observation_id != row["observation_id"]
            or value.observation_hash != row["observation_hash"]
            or value.ledger_entry_id != row["ledger_entry_id"]
            or value.evaluation_id != row["evaluation_id"]
            or value.token_address != row["token_address"]
            or value.horizon_seconds != row["horizon_seconds"]
            or value.status.value != row["status"]
        ):
            raise ValueError("outcome observation row/payload mismatch")
        return value

    @staticmethod
    def _task(row: sqlite3.Row) -> OutcomeObservationTaskV1:
        return OutcomeObservationTaskV1(
            row["task_id"], row["ledger_entry_id"], row["evaluation_id"],
            row["chain"], row["network"], row["token_address"],
            int(row["horizon_seconds"]), row["target_at_utc"], row["policy_digest"],
            OutcomeSchedulerStateV1(row["state"]), int(row["attempt_count"]),
            row["last_observation_id"], row["last_error_code"],
            row["created_at_utc"], row["updated_at_utc"],
        )

    def schedule(
        self, *, ledger_entry_id: str, evaluation_id: str, chain: str,
        network: str, token_address: str, horizon_seconds: int,
        target_at_utc: str, policy: OutcomeObservationPolicyV1,
        now_utc: str,
    ) -> OutcomeObservationTaskV1:
        task_id = outcome_task_id_v1(
            ledger_entry_id, horizon_seconds, policy.policy_digest,
        )
        now = canonical_utc(now_utc)
        target = canonical_utc(target_at_utc)
        state = (
            OutcomeSchedulerStateV1.OBSERVABLE
            if now >= target else OutcomeSchedulerStateV1.WAITING_HORIZON
        )
        self._connection.execute(
            """INSERT OR IGNORE INTO outcome_observation_task_v1(
                   task_id,ledger_entry_id,evaluation_id,chain,network,token_address,
                   horizon_seconds,target_at_utc,policy_digest,state,attempt_count,
                   last_observation_id,last_error_code,created_at_utc,updated_at_utc,
                   schema_version
               ) VALUES(?,?,?,?,?,?,?,?,?,?,0,NULL,NULL,?,?,?)""",
            (
                task_id, ledger_entry_id, evaluation_id, chain.lower(), network.lower(),
                token_address, horizon_seconds, target, policy.policy_digest,
                state.value, now, now, OUTCOME_TASK_SCHEMA_V1,
            ),
        )
        row = self._connection.execute(
            "SELECT * FROM outcome_observation_task_v1 WHERE task_id=?", (task_id,),
        ).fetchone()
        if row is None:
            raise RuntimeError("outcome task disappeared")
        expected = (
            ledger_entry_id, evaluation_id, chain.lower(), network.lower(),
            token_address, horizon_seconds, target, policy.policy_digest,
        )
        actual = tuple(row[name] for name in (
            "ledger_entry_id", "evaluation_id", "chain", "network", "token_address",
            "horizon_seconds", "target_at_utc", "policy_digest",
        ))
        if actual != expected:
            raise OutcomeObservationContradictionV1(
                OutcomeObservationContradictionCodeV1.LOGICAL_IDENTITY_PAYLOAD_MISMATCH,
                task_id,
            )
        return self._task(row)

    def advance_horizons(self, *, boundary_utc: str) -> int:
        boundary = canonical_utc(boundary_utc)
        return self._connection.execute(
            """UPDATE outcome_observation_task_v1
               SET state='OBSERVABLE',updated_at_utc=?
               WHERE state IN ('PENDING','WAITING_HORIZON') AND target_at_utc<=?""",
            (boundary, boundary),
        ).rowcount

    def requeue_missing(self, *, task_id: str, boundary_utc: str) -> bool:
        boundary = canonical_utc(boundary_utc)
        changed = self._connection.execute(
            """UPDATE outcome_observation_task_v1
               SET state='OBSERVABLE',last_error_code=NULL,updated_at_utc=?
               WHERE task_id=? AND state='MISSING_INPUT' AND target_at_utc<=?""",
            (boundary, task_id, boundary),
        ).rowcount
        return bool(changed)

    def ready_tasks(self, *, limit: int) -> tuple[OutcomeObservationTaskV1, ...]:
        if type(limit) is not int or limit < 1:
            raise ValueError("ready task limit must be positive")
        rows = self._connection.execute(
            """SELECT * FROM outcome_observation_task_v1
               WHERE state='OBSERVABLE'
               ORDER BY token_address,target_at_utc,horizon_seconds,task_id"""
        ).fetchall()
        per_token: dict[str, list[sqlite3.Row]] = {}
        for row in rows:
            per_token.setdefault(row["token_address"], []).append(row)
        if not per_token:
            return ()
        last = self._connection.execute(
            "SELECT last_scheduled_token FROM outcome_observation_meta_v1 WHERE singleton=1"
        ).fetchone()[0]
        tokens = sorted(per_token)
        if last in tokens:
            offset = tokens.index(last) + 1
            tokens = tokens[offset:] + tokens[:offset]
        selected: list[sqlite3.Row] = []
        depth = 0
        while len(selected) < limit:
            progressed = False
            for token in tokens:
                if depth < len(per_token[token]) and len(selected) < limit:
                    selected.append(per_token[token][depth])
                    progressed = True
            if not progressed:
                break
            depth += 1
        return tuple(self._task(row) for row in selected)

    def start_attempt(self, task_id: str, *, now_utc: str) -> None:
        self._connection.execute(
            """UPDATE outcome_observation_task_v1
               SET attempt_count=attempt_count+1,last_error_code=NULL,updated_at_utc=?
               WHERE task_id=? AND state='OBSERVABLE'""",
            (canonical_utc(now_utc), task_id),
        )

    def record(
        self, task_id: str, observation: OutcomeObservationV1, *,
        _failpoint: str | None = None,
    ) -> OutcomeObservationV1:
        if not isinstance(observation, OutcomeObservationV1):
            raise TypeError("validated OutcomeObservationV1 required")
        payload = _observation_json(observation)
        self._connection.execute("BEGIN IMMEDIATE")
        committed = False
        try:
            task = self._connection.execute(
                "SELECT * FROM outcome_observation_task_v1 WHERE task_id=?", (task_id,),
            ).fetchone()
            if task is None:
                raise ValueError("outcome task is missing")
            if (
                task["ledger_entry_id"] != observation.ledger_entry_id
                or int(task["horizon_seconds"]) != observation.horizon_seconds
                or task["evaluation_id"] != observation.evaluation_id
                or task["token_address"] != observation.token_address
            ):
                raise OutcomeObservationContradictionV1(
                    OutcomeObservationContradictionCodeV1.LOGICAL_IDENTITY_PAYLOAD_MISMATCH,
                    task_id,
                )
            existing = self._connection.execute(
                "SELECT * FROM outcome_observation_v1 WHERE observation_id=?",
                (observation.observation_id,),
            ).fetchone()
            if existing is not None and (
                existing["content_json"] != payload
                or existing["observation_hash"] != observation.observation_hash
            ):
                raise OutcomeObservationContradictionV1(
                    OutcomeObservationContradictionCodeV1.LOGICAL_IDENTITY_PAYLOAD_MISMATCH,
                    observation.observation_id,
                )
            if _failpoint == "BEFORE_OBSERVATION_INSERT":
                raise OutcomeObservationCrashInjectionV1(_failpoint)
            if existing is None:
                self._connection.execute(
                    """INSERT INTO outcome_observation_v1(
                           observation_id,ledger_entry_id,evaluation_id,chain,network,
                           token_address,horizon_seconds,decision,risk_decision,status,
                           reference_evidence_id,target_evidence_id,evaluation_boundary_utc,
                           recorded_at_utc,observation_hash,content_json,schema_version
                       ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (
                        observation.observation_id, observation.ledger_entry_id,
                        observation.evaluation_id, observation.chain, observation.network,
                        observation.token_address, observation.horizon_seconds,
                        observation.decision, observation.risk_decision,
                        observation.status.value,
                        None if observation.reference is None else observation.reference.evidence_id,
                        None if observation.target is None else observation.target.evidence_id,
                        observation.evaluation_boundary_utc, observation.recorded_at_utc,
                        observation.observation_hash, payload, observation.schema_version,
                    ),
                )
            if _failpoint in {
                "AFTER_OBSERVATION_INSERT", "BEFORE_SCHEDULER_STATE_COMMIT",
            }:
                raise OutcomeObservationCrashInjectionV1(_failpoint)
            state = {
                OutcomeObservationStatusV1.COMPLETE: OutcomeSchedulerStateV1.RECORDED,
                OutcomeObservationStatusV1.PARTIAL: OutcomeSchedulerStateV1.RECORDED,
                OutcomeObservationStatusV1.NOT_APPLICABLE: OutcomeSchedulerStateV1.RECORDED,
                OutcomeObservationStatusV1.MISSING_INPUT: OutcomeSchedulerStateV1.MISSING_INPUT,
                OutcomeObservationStatusV1.INVALID: OutcomeSchedulerStateV1.FAILED,
            }[observation.status]
            self._connection.execute(
                """UPDATE outcome_observation_task_v1 SET
                       state=?,last_observation_id=?,last_error_code=?,updated_at_utc=?
                   WHERE task_id=?""",
                (
                    state.value, observation.observation_id,
                    None if state is OutcomeSchedulerStateV1.RECORDED
                    else observation.reason_codes[0] if observation.reason_codes else state.value,
                    observation.recorded_at_utc, task_id,
                ),
            )
            self._connection.execute(
                """UPDATE outcome_observation_meta_v1 SET last_scheduled_token=?
                   WHERE singleton=1""",
                (observation.token_address,),
            )
            if _failpoint == "AFTER_TASK_UPDATE":
                raise OutcomeObservationCrashInjectionV1(_failpoint)
            if _failpoint == "BEFORE_COMMIT":
                raise OutcomeObservationCrashInjectionV1(_failpoint)
            self._connection.execute("COMMIT")
            committed = True
            if _failpoint in {"AFTER_COMMIT", "AFTER_OUTCOME_APPEND"}:
                raise OutcomeObservationCrashInjectionV1(_failpoint)
            return observation
        except BaseException:
            if not committed and self._connection.in_transaction:
                self._connection.execute("ROLLBACK")
            raise

    def fail_task(self, task_id: str, *, code: str, now_utc: str) -> None:
        self._connection.execute(
            """UPDATE outcome_observation_task_v1 SET
                   state='FAILED',last_error_code=?,updated_at_utc=? WHERE task_id=?""",
            (code, canonical_utc(now_utc), task_id),
        )

    def get(self, observation_id: str) -> OutcomeObservationV1 | None:
        row = self._connection.execute(
            "SELECT * FROM outcome_observation_v1 WHERE observation_id=?",
            (observation_id,),
        ).fetchone()
        return None if row is None else self._observation(row)

    def get_by_outcome_id(self, outcome_observation_id: str) -> OutcomeObservationV1 | None:
        return self.get(outcome_observation_id)

    def get_task(self, task_id: str) -> OutcomeObservationTaskV1 | None:
        row = self._connection.execute(
            "SELECT * FROM outcome_observation_task_v1 WHERE task_id=?", (task_id,),
        ).fetchone()
        return None if row is None else self._task(row)

    def _list(self, where: str = "", parameters: tuple[Any, ...] = ()) -> tuple[OutcomeObservationV1, ...]:
        sql = "SELECT * FROM outcome_observation_v1"
        if where:
            sql += " WHERE " + where
        sql += " ORDER BY sequence"
        return tuple(self._observation(row) for row in self._connection.execute(sql, parameters))

    def list_by_ledger_entry(self, ledger_entry_id: str) -> tuple[OutcomeObservationV1, ...]:
        return self._list("ledger_entry_id=?", (ledger_entry_id,))

    def list_by_evaluation(self, evaluation_id: str) -> tuple[OutcomeObservationV1, ...]:
        return self._list("evaluation_id=?", (evaluation_id,))

    def list_by_token(
        self, *, chain: str, network: str, token_address: str,
    ) -> tuple[OutcomeObservationV1, ...]:
        return self._list(
            "chain=? AND network=? AND token_address=?",
            (chain.lower(), network.lower(), token_address),
        )

    def list_by_horizon(self, horizon_seconds: int) -> tuple[OutcomeObservationV1, ...]:
        return self._list("horizon_seconds=?", (horizon_seconds,))

    def list_by_decision(self, decision: str) -> tuple[OutcomeObservationV1, ...]:
        return self._list("decision=?", (decision,))

    def list_by_risk_decision(self, risk_decision: str) -> tuple[OutcomeObservationV1, ...]:
        return self._list("risk_decision=?", (risk_decision,))

    def latest_outcome_for_entry(
        self, ledger_entry_id: str, *, horizon_seconds: int | None = None,
        recorded_at_or_before_utc: str | None = None,
    ) -> OutcomeObservationV1 | None:
        clauses = ["ledger_entry_id=?"]
        parameters: list[Any] = [ledger_entry_id]
        if horizon_seconds is not None:
            clauses.append("horizon_seconds=?")
            parameters.append(horizon_seconds)
        if recorded_at_or_before_utc is not None:
            clauses.append("julianday(recorded_at_utc)<=julianday(?)")
            parameters.append(canonical_utc(recorded_at_or_before_utc))
        row = self._connection.execute(
            "SELECT * FROM outcome_observation_v1 WHERE "
            + " AND ".join(clauses) + " ORDER BY sequence DESC LIMIT 1",
            tuple(parameters),
        ).fetchone()
        return None if row is None else self._observation(row)

    def list_missing(self) -> tuple[OutcomeObservationV1, ...]:
        return self._list("status='MISSING_INPUT'")

    def observations(self) -> tuple[OutcomeObservationV1, ...]:
        """Return every immutable observation in durable append order."""
        return self._list()

    @property
    def observation_head(self) -> int:
        return self._connection.execute("SELECT COALESCE(MAX(sequence),0) FROM outcome_observation_v1").fetchone()[0]

    def observation_headers_after(self, sequence: int, head: int, *, limit: int = 1024):
        return self._connection.execute("""SELECT sequence,ledger_entry_id,horizon_seconds,observation_id,status
            FROM outcome_observation_v1 WHERE sequence>? AND sequence<=? ORDER BY sequence LIMIT ?""",
                                        (sequence, head, limit)).fetchall()

    def latest_observation_id(self, entry_id: str, horizon: int) -> str | None:
        row = self._connection.execute("""SELECT observation_id FROM outcome_observation_v1
            WHERE ledger_entry_id=? AND horizon_seconds=? ORDER BY sequence DESC LIMIT 1""",
                                        (entry_id, horizon)).fetchone()
        return row[0] if row is not None else None

    def observation_status(self, observation_id: str) -> str | None:
        row = self._connection.execute("SELECT status FROM outcome_observation_v1 WHERE observation_id=?",
                                       (observation_id,)).fetchone()
        return row[0] if row is not None else None

    def verify_bounded_consistency(
        self, tail: int = BOUNDED_CONSISTENCY_TAIL_V1,
    ) -> int:
        """O(tail) restart check that replaces a full ``observations()`` pass.

        (a) sequences must be contiguous from 1 (``INTEGER PRIMARY KEY
        AUTOINCREMENT`` assigns 1 first and rows are append-only), and (b) the
        last ``tail`` rows are fully decoded and hash-checked by the same
        ``_observation`` validation a full read uses.  Raises ``ValueError``
        for a gap (the exception type a failed full decode also raises) and
        whatever ``_observation`` raises otherwise.  A row corrupted earlier
        than the tail is NOT seen here; the clean close path
        (``final_report`` -> ``observations()``) decodes every row.
        Returns the number of rows decoded.
        """
        if type(tail) is not int or tail < 1:
            raise ValueError("tail must be a positive integer")
        count, first, last = self._connection.execute(
            "SELECT COUNT(*),MIN(sequence),MAX(sequence) FROM outcome_observation_v1"
        ).fetchone()
        if count == 0:
            return 0
        if first != 1 or count != last - first + 1:
            raise ValueError("outcome observation sequence is not contiguous")
        rows = self._connection.execute(
            "SELECT * FROM outcome_observation_v1 ORDER BY sequence DESC LIMIT ?",
            (tail,),
        ).fetchall()
        for row in rows:
            self._observation(row)
        return len(rows)

    def latest_for_task(self, task_id: str) -> OutcomeObservationV1 | None:
        row = self._connection.execute(
            """SELECT o.* FROM outcome_observation_task_v1 t
               JOIN outcome_observation_v1 o ON o.ledger_entry_id=t.ledger_entry_id
                    AND o.horizon_seconds=t.horizon_seconds
               WHERE t.task_id=? ORDER BY o.sequence DESC LIMIT 1""",
            (task_id,),
        ).fetchone()
        return None if row is None else self._observation(row)

    def tasks(self) -> tuple[OutcomeObservationTaskV1, ...]:
        return tuple(self._task(row) for row in self._connection.execute(
            "SELECT * FROM outcome_observation_task_v1 ORDER BY target_at_utc,task_id"
        ))

    def next_cycle(self) -> int:
        self._connection.execute(
            "UPDATE outcome_observation_meta_v1 SET cycle=cycle+1 WHERE singleton=1"
        )
        return int(self._connection.execute(
            "SELECT cycle FROM outcome_observation_meta_v1 WHERE singleton=1"
        ).fetchone()[0])

    def append_telemetry(self, *, cycle: int, recorded_at_utc: str, payload: dict) -> None:
        serialized = json.dumps(
            payload, sort_keys=True, separators=(",", ":"), allow_nan=False,
        )
        row = self._connection.execute(
            "SELECT payload_json FROM outcome_observation_telemetry_v1 WHERE cycle=?",
            (cycle,),
        ).fetchone()
        if row is not None and row[0] != serialized:
            raise OutcomeObservationContradictionV1(
                OutcomeObservationContradictionCodeV1.LOGICAL_IDENTITY_PAYLOAD_MISMATCH,
                f"telemetry:{cycle}",
            )
        self._connection.execute(
            """INSERT OR IGNORE INTO outcome_observation_telemetry_v1(
                   cycle,recorded_at_utc,payload_json) VALUES(?,?,?)""",
            (cycle, canonical_utc(recorded_at_utc), serialized),
        )

    def telemetry(self) -> tuple[dict[str, Any], ...]:
        return tuple(json.loads(row[0]) for row in self._connection.execute(
            "SELECT payload_json FROM outcome_observation_telemetry_v1 ORDER BY cycle"
        ))

    def stats(self) -> dict[str, Any]:
        statuses = dict(self._connection.execute(
            "SELECT status,COUNT(*) FROM outcome_observation_v1 GROUP BY status"
        ).fetchall())
        states = dict(self._connection.execute(
            "SELECT state,COUNT(*) FROM outcome_observation_task_v1 GROUP BY state"
        ).fetchall())
        horizons = {
            str(row[0]): int(row[1]) for row in self._connection.execute(
                "SELECT horizon_seconds,COUNT(*) FROM outcome_observation_v1 GROUP BY horizon_seconds"
            )
        }
        sources = {
            row[0]: int(row[1]) for row in self._connection.execute(
                """SELECT COALESCE(reference_evidence_id,'MISSING_INPUT'),COUNT(*)
                   FROM outcome_observation_v1 GROUP BY reference_evidence_id"""
            )
        }
        by_horizon: dict[str, dict[str, int]] = {}
        for row in self._connection.execute(
            """SELECT t.horizon_seconds,
                      COUNT(*) AS scheduled,
                      SUM(CASE WHEN t.attempt_count>0 THEN 1 ELSE 0 END) AS observable,
                      SUM(CASE WHEN o.status='COMPLETE' THEN 1 ELSE 0 END) AS complete,
                      SUM(CASE WHEN o.status='PARTIAL' THEN 1 ELSE 0 END) AS partial,
                      SUM(CASE WHEN o.status='MISSING_INPUT' THEN 1 ELSE 0 END) AS missing_input,
                      SUM(CASE WHEN o.status='INVALID' THEN 1 ELSE 0 END) AS invalid,
                      SUM(CASE WHEN o.status='NOT_APPLICABLE' THEN 1 ELSE 0 END) AS not_applicable
               FROM outcome_observation_task_v1 t
               LEFT JOIN outcome_observation_v1 o
                 ON o.observation_id=t.last_observation_id
               GROUP BY t.horizon_seconds ORDER BY t.horizon_seconds"""
        ):
            by_horizon[str(row[0])] = {
                "scheduled": int(row[1]), "observable": int(row[2] or 0),
                "COMPLETE": int(row[3] or 0), "PARTIAL": int(row[4] or 0),
                "MISSING_INPUT": int(row[5] or 0), "INVALID": int(row[6] or 0),
                "NOT_APPLICABLE": int(row[7] or 0),
            }
        return {
            "observations_total": sum(int(value) for value in statuses.values()),
            "counts_by_status": {str(key): int(value) for key, value in statuses.items()},
            "counts_by_scheduler_state": {str(key): int(value) for key, value in states.items()},
            "counts_by_horizon": horizons,
            "counts_by_reference_evidence": sources,
            "by_horizon": by_horizon,
        }

    def close(self) -> None:
        self._connection.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()


class OutcomeObservationReaderV1(OutcomeObservationStoreV1):
    """Read-only query surface for an existing outcome store."""

    def __init__(self, path: str | Path):
        self.path = Path(path)
        self._connection = sqlite3.connect(
            f"file:{self.path.resolve().as_posix()}?mode=ro", uri=True,
        )
        self._connection.row_factory = sqlite3.Row


__all__ = [
    "OUTCOME_STORE_SCHEMA_V1", "OUTCOME_TASK_SCHEMA_V1",
    "OutcomeObservationCrashInjectionV1", "OutcomeObservationReaderV1",
    "OutcomeObservationStoreV1", "OutcomeObservationTaskV1", "outcome_task_id_v1",
]
