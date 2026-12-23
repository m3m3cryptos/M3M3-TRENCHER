"""Durable scheduler state for V6.8.3a prospective evidence capture."""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from datetime import timedelta
import json
from pathlib import Path
import sqlite3
from typing import Any, Iterable

from m3m3.decision.prospective_evidence_contract_v1 import (
    PROSPECTIVE_CAPTURE_TASK_SCHEMA_V1,
    ProspectiveCapturePolicyV1,
    ProspectiveCaptureStateV1,
    prospective_capture_task_id_v1,
)
from m3m3.decision.shadow_decision_ledger_contract_v1 import (
    ShadowDecisionLedgerEntryV1,
)
from m3m3.decision.signal_contract_v1 import canonical_utc, parse_utc


PROSPECTIVE_CAPTURE_STORE_SCHEMA_V1 = "m3m3-prospective-evidence-capture-store/v1"


class ProspectiveCaptureCrashInjectionV1(RuntimeError):
    """Test-only interruption at a named durable checkpoint."""


SCHEMA_SQL = f"""
CREATE TABLE IF NOT EXISTS prospective_capture_meta_v1 (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    run_id TEXT NOT NULL,
    policy_digest TEXT NOT NULL,
    cursor_sequence INTEGER NOT NULL,
    cursor_entry_id TEXT,
    cycle INTEGER NOT NULL,
    last_scheduled_token TEXT,
    last_dataset_observation_count INTEGER NOT NULL,
    dataset_build_number INTEGER NOT NULL,
    schema_version TEXT NOT NULL CHECK(schema_version='{PROSPECTIVE_CAPTURE_STORE_SCHEMA_V1}')
);
CREATE TABLE IF NOT EXISTS prospective_capture_task_v1 (
    task_id TEXT PRIMARY KEY,
    ledger_sequence INTEGER NOT NULL,
    ledger_entry_id TEXT NOT NULL,
    evaluation_id TEXT NOT NULL,
    chain TEXT NOT NULL,
    network TEXT NOT NULL,
    token_address TEXT NOT NULL,
    analytical_decision TEXT NOT NULL,
    risk_decision TEXT NOT NULL,
    decision_evaluated_at_utc TEXT NOT NULL,
    horizon_seconds INTEGER NOT NULL,
    target_at_utc TEXT NOT NULL,
    policy_digest TEXT NOT NULL,
    state TEXT NOT NULL,
    observation_id TEXT,
    dataset_build_id TEXT,
    last_error_code TEXT,
    attempt_count INTEGER NOT NULL,
    created_at_utc TEXT NOT NULL,
    updated_at_utc TEXT NOT NULL,
    schema_version TEXT NOT NULL CHECK(schema_version='{PROSPECTIVE_CAPTURE_TASK_SCHEMA_V1}'),
    UNIQUE(ledger_entry_id,horizon_seconds,policy_digest)
);
CREATE INDEX IF NOT EXISTS pce_task_ready
    ON prospective_capture_task_v1(state,target_at_utc,token_address,task_id);
CREATE INDEX IF NOT EXISTS pce_task_ledger
    ON prospective_capture_task_v1(ledger_sequence,horizon_seconds,task_id);
CREATE INDEX IF NOT EXISTS pce_task_token
    ON prospective_capture_task_v1(chain,network,token_address,state,target_at_utc);
CREATE INDEX IF NOT EXISTS pce_task_deadline
    ON prospective_capture_task_v1(target_at_utc,horizon_seconds);
CREATE INDEX IF NOT EXISTS pce_task_deadline_julian
    ON prospective_capture_task_v1(julianday(target_at_utc),horizon_seconds);
CREATE INDEX IF NOT EXISTS pce_task_oldest_due
    ON prospective_capture_task_v1(target_at_utc) WHERE state NOT IN ('DATASET_RECORDED','FAILED');
CREATE INDEX IF NOT EXISTS pce_task_reference_window
    ON prospective_capture_task_v1(token_address,state,julianday(decision_evaluated_at_utc));
CREATE INDEX IF NOT EXISTS pce_task_target_window
    ON prospective_capture_task_v1(token_address,state,julianday(target_at_utc));
CREATE TRIGGER IF NOT EXISTS pce_task_no_delete
    BEFORE DELETE ON prospective_capture_task_v1 BEGIN
    SELECT RAISE(ABORT, 'capture tasks cannot be deleted'); END;
CREATE TABLE IF NOT EXISTS prospective_capture_transition_v1 (
    transition_sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id TEXT NOT NULL,
    from_state TEXT,
    to_state TEXT NOT NULL,
    reason_code TEXT NOT NULL,
    transitioned_at_utc TEXT NOT NULL,
    observation_id TEXT,
    dataset_build_id TEXT
);
CREATE INDEX IF NOT EXISTS pce_transition_task
    ON prospective_capture_transition_v1(task_id,transition_sequence);
CREATE TRIGGER IF NOT EXISTS pce_transition_no_update
    BEFORE UPDATE ON prospective_capture_transition_v1 BEGIN
    SELECT RAISE(ABORT, 'capture transitions are append-only'); END;
CREATE TRIGGER IF NOT EXISTS pce_transition_no_delete
    BEFORE DELETE ON prospective_capture_transition_v1 BEGIN
    SELECT RAISE(ABORT, 'capture transitions are append-only'); END;
CREATE TABLE IF NOT EXISTS prospective_capture_dataset_build_v1 (
    build_number INTEGER PRIMARY KEY,
    build_id TEXT NOT NULL,
    root TEXT NOT NULL,
    dataset_digest TEXT NOT NULL,
    row_count INTEGER NOT NULL,
    observation_count INTEGER NOT NULL,
    created_at_utc TEXT NOT NULL,
    UNIQUE(build_id,observation_count)
);
CREATE TABLE IF NOT EXISTS prospective_capture_warning_v1 (
    warning_sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    cycle INTEGER NOT NULL,
    code TEXT NOT NULL,
    emitted_at_utc TEXT NOT NULL,
    detail_json TEXT NOT NULL,
    UNIQUE(cycle,code)
);
CREATE TABLE IF NOT EXISTS prospective_capture_telemetry_v1 (
    cycle INTEGER PRIMARY KEY,
    recorded_at_utc TEXT NOT NULL,
    payload_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS pce_warning_code ON prospective_capture_warning_v1(code,cycle);
"""

RETRY_STATES = "'DISCOVERED','WAITING_REFERENCE','WAITING_HORIZON','MISSING_INPUT'"
RETRY_SCHEMA_SQL = f"""
BEGIN IMMEDIATE;
CREATE TABLE IF NOT EXISTS prospective_capture_retry_v1 (
    task_id TEXT PRIMARY KEY, next_at TEXT
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS pce_retry_next ON prospective_capture_retry_v1(next_at);
CREATE TABLE IF NOT EXISTS prospective_capture_cursors_v1 (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1), fused_rowid INTEGER NOT NULL,
    fused_boundary TEXT, observation_sequence INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS prospective_capture_future_fused_v1 (
    rowid INTEGER PRIMARY KEY, token_address TEXT NOT NULL, chain TEXT NOT NULL, fused_day REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS pce_future_fused_due ON prospective_capture_future_fused_v1(fused_day);
CREATE TABLE IF NOT EXISTS prospective_capture_pending_price_v1 (
    rowid INTEGER PRIMARY KEY, token_address TEXT NOT NULL, chain TEXT NOT NULL,
    observed_day REAL NOT NULL, available_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS pce_pending_price_due ON prospective_capture_pending_price_v1(available_at);
INSERT OR IGNORE INTO prospective_capture_retry_v1
    SELECT task_id,'' FROM prospective_capture_task_v1 WHERE state IN ({RETRY_STATES})
     AND NOT EXISTS(SELECT 1 FROM prospective_capture_cursors_v1);
INSERT OR IGNORE INTO prospective_capture_cursors_v1 VALUES(1,0,NULL,0);
CREATE TRIGGER IF NOT EXISTS pce_retry_insert AFTER INSERT ON prospective_capture_task_v1
WHEN NEW.state IN ({RETRY_STATES})
BEGIN INSERT INTO prospective_capture_retry_v1 VALUES(NEW.task_id,''); END;
CREATE TRIGGER IF NOT EXISTS pce_retry_update AFTER UPDATE OF state ON prospective_capture_task_v1
WHEN OLD.state<>NEW.state
BEGIN
    DELETE FROM prospective_capture_retry_v1 WHERE task_id=NEW.task_id;
    INSERT INTO prospective_capture_retry_v1 SELECT NEW.task_id,'' WHERE NEW.state IN ({RETRY_STATES});
END;
COMMIT;
"""


@dataclass(frozen=True)
class ProspectiveCaptureTaskV1:
    task_id: str
    ledger_sequence: int
    ledger_entry_id: str
    evaluation_id: str
    chain: str
    network: str
    token_address: str
    analytical_decision: str
    risk_decision: str
    decision_evaluated_at_utc: str
    horizon_seconds: int
    target_at_utc: str
    policy_digest: str
    state: ProspectiveCaptureStateV1
    observation_id: str | None
    dataset_build_id: str | None
    last_error_code: str | None
    attempt_count: int
    created_at_utc: str
    updated_at_utc: str


class ProspectiveCaptureStateStoreV1:
    """Mutable orchestration state with an append-only transition audit."""

    def __init__(
        self, path: str | Path, *, run_id: str,
        policy: ProspectiveCapturePolicyV1,
    ) -> None:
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
        if not self._connection.execute("""SELECT 1 FROM sqlite_schema
                WHERE name='prospective_capture_cursors_v1' AND type='table'""").fetchone():
            self._connection.executescript(RETRY_SCHEMA_SQL)
        self._connection.execute(
            """INSERT OR IGNORE INTO prospective_capture_meta_v1(
                   singleton,run_id,policy_digest,cursor_sequence,cursor_entry_id,
                   cycle,last_scheduled_token,last_dataset_observation_count,
                   dataset_build_number,schema_version
               ) VALUES(1,?,?,0,NULL,0,NULL,0,0,?)""",
            (run_id, policy.policy_digest, PROSPECTIVE_CAPTURE_STORE_SCHEMA_V1),
        )
        meta = self._meta()
        if meta["run_id"] != run_id or meta["policy_digest"] != policy.policy_digest:
            self.close()
            raise ValueError("capture root policy/run identity mismatch")
        try:
            self.verify(policy=policy)
        except BaseException:
            self.close()
            raise

    def _meta(self) -> sqlite3.Row:
        row = self._connection.execute(
            "SELECT * FROM prospective_capture_meta_v1 WHERE singleton=1"
        ).fetchone()
        if row is None:
            raise RuntimeError("prospective capture metadata is missing")
        return row

    @staticmethod
    def _task(row: sqlite3.Row) -> ProspectiveCaptureTaskV1:
        return ProspectiveCaptureTaskV1(
            row["task_id"], int(row["ledger_sequence"]), row["ledger_entry_id"],
            row["evaluation_id"], row["chain"], row["network"],
            row["token_address"], row["analytical_decision"], row["risk_decision"],
            row["decision_evaluated_at_utc"], int(row["horizon_seconds"]),
            row["target_at_utc"], row["policy_digest"],
            ProspectiveCaptureStateV1(row["state"]), row["observation_id"],
            row["dataset_build_id"], row["last_error_code"],
            int(row["attempt_count"]), row["created_at_utc"], row["updated_at_utc"],
        )

    @property
    def cursor_sequence(self) -> int:
        return int(self._meta()["cursor_sequence"])

    @property
    def cursor_entry_id(self) -> str | None:
        return self._meta()["cursor_entry_id"]

    @property
    def cycle(self) -> int:
        return int(self._meta()["cycle"])

    @property
    def last_dataset_observation_count(self) -> int:
        return int(self._meta()["last_dataset_observation_count"])

    @property
    def next_dataset_build_number(self) -> int:
        return int(self._meta()["dataset_build_number"]) + 1

    def next_cycle(self) -> int:
        self._connection.execute(
            "UPDATE prospective_capture_meta_v1 SET cycle=cycle+1 WHERE singleton=1"
        )
        return self.cycle

    def verify(self, *, policy: ProspectiveCapturePolicyV1) -> None:
        """Fail closed on cursor, identity, or schedule discontinuity."""
        meta = self._meta()
        cursor = int(meta["cursor_sequence"])
        rows = self._connection.execute(
            "SELECT * FROM prospective_capture_task_v1 ORDER BY ledger_sequence,horizon_seconds"
        ).fetchall()
        grouped: dict[int, list[sqlite3.Row]] = {}
        for row in rows:
            sequence = int(row["ledger_sequence"])
            grouped.setdefault(sequence, []).append(row)
            expected_id = prospective_capture_task_id_v1(
                row["ledger_entry_id"], int(row["horizon_seconds"]),
                policy.policy_digest,
            )
            if (
                row["task_id"] != expected_id
                or row["policy_digest"] != policy.policy_digest
                or row["state"] not in {state.value for state in ProspectiveCaptureStateV1}
            ):
                raise ValueError("capture task identity/state verification failed")
        if set(grouped) != set(range(1, cursor + 1)):
            raise ValueError("capture scheduler sequence discontinuity")
        expected_horizons = set(policy.horizons_seconds)
        for sequence, values in grouped.items():
            if (
                {int(row["horizon_seconds"]) for row in values} != expected_horizons
                or len({row["ledger_entry_id"] for row in values}) != 1
            ):
                raise ValueError(f"capture scheduler horizon discontinuity:{sequence}")
        if cursor == 0:
            if meta["cursor_entry_id"] is not None:
                raise ValueError("capture cursor identity mismatch")
        elif grouped[cursor][0]["ledger_entry_id"] != meta["cursor_entry_id"]:
            raise ValueError("capture cursor identity mismatch")

    def discover_entry(
        self, entry: ShadowDecisionLedgerEntryV1, *,
        policy: ProspectiveCapturePolicyV1, now_utc: str,
        _failpoint: str | None = None,
    ) -> int:
        if not isinstance(entry, ShadowDecisionLedgerEntryV1):
            raise TypeError("validated decision ledger entry required")
        now = canonical_utc(now_utc)
        self._connection.execute("BEGIN IMMEDIATE")
        try:
            meta = self._meta()
            cursor = int(meta["cursor_sequence"])
            if entry.sequence <= cursor:
                self._connection.execute("COMMIT")
                return 0
            if entry.sequence != cursor + 1:
                raise ValueError("decision ledger discovery sequence gap")
            content = entry.content
            inserted = 0
            for horizon in policy.horizons_seconds:
                target = (
                    parse_utc(content.evaluated_at_utc)
                    + timedelta(seconds=horizon)
                ).isoformat(timespec="microseconds").replace("+00:00", "Z")
                task_id = prospective_capture_task_id_v1(
                    entry.ledger_entry_id, horizon, policy.policy_digest,
                )
                changed = self._connection.execute(
                    """INSERT OR IGNORE INTO prospective_capture_task_v1(
                           task_id,ledger_sequence,ledger_entry_id,evaluation_id,
                           chain,network,token_address,analytical_decision,risk_decision,
                           decision_evaluated_at_utc,horizon_seconds,target_at_utc,
                           policy_digest,state,observation_id,dataset_build_id,
                           last_error_code,attempt_count,created_at_utc,updated_at_utc,
                           schema_version
                       ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,'DISCOVERED',NULL,NULL,
                                NULL,0,?,?,?)""",
                    (
                        task_id, entry.sequence, entry.ledger_entry_id,
                        content.evaluation_id, content.chain, content.network,
                        content.token_address, content.analytical_decision,
                        content.risk_decision, content.evaluated_at_utc, horizon,
                        target, policy.policy_digest, now, now,
                        PROSPECTIVE_CAPTURE_TASK_SCHEMA_V1,
                    ),
                ).rowcount
                stored = self._connection.execute(
                    "SELECT * FROM prospective_capture_task_v1 WHERE task_id=?",
                    (task_id,),
                ).fetchone()
                if stored is None or tuple(stored[name] for name in (
                    "ledger_sequence", "ledger_entry_id", "evaluation_id", "chain",
                    "network", "token_address", "analytical_decision", "risk_decision",
                    "decision_evaluated_at_utc", "horizon_seconds", "target_at_utc",
                    "policy_digest",
                )) != (
                    entry.sequence, entry.ledger_entry_id, content.evaluation_id,
                    content.chain, content.network, content.token_address,
                    content.analytical_decision, content.risk_decision,
                    content.evaluated_at_utc, horizon, target, policy.policy_digest,
                ):
                    raise ValueError("capture task logical identity contradiction")
                if changed:
                    inserted += 1
                    self._connection.execute(
                        """INSERT INTO prospective_capture_transition_v1(
                               task_id,from_state,to_state,reason_code,
                               transitioned_at_utc,observation_id,dataset_build_id
                           ) VALUES(?,NULL,'DISCOVERED','DECISION_DISCOVERED',?,NULL,NULL)""",
                        (task_id, now),
                    )
            if _failpoint == "AFTER_SCHEDULE_INSERT":
                raise ProspectiveCaptureCrashInjectionV1(_failpoint)
            self._connection.execute(
                """UPDATE prospective_capture_meta_v1 SET
                       cursor_sequence=?,cursor_entry_id=? WHERE singleton=1""",
                (entry.sequence, entry.ledger_entry_id),
            )
            self._connection.execute("COMMIT")
            return inserted
        except BaseException:
            if self._connection.in_transaction:
                self._connection.execute("ROLLBACK")
            raise

    def get_task(self, task_id: str) -> ProspectiveCaptureTaskV1 | None:
        row = self._connection.execute(
            "SELECT * FROM prospective_capture_task_v1 WHERE task_id=?", (task_id,),
        ).fetchone()
        return None if row is None else self._task(row)

    def tasks(
        self, *, states: Iterable[ProspectiveCaptureStateV1 | str] | None = None,
    ) -> tuple[ProspectiveCaptureTaskV1, ...]:
        parameters: tuple[Any, ...] = ()
        sql = "SELECT * FROM prospective_capture_task_v1"
        if states is not None:
            values = tuple(
                state.value if isinstance(state, ProspectiveCaptureStateV1) else str(state)
                for state in states
            )
            if not values:
                return ()
            sql += " WHERE state IN (" + ",".join("?" for _ in values) + ")"
            parameters = values
        sql += " ORDER BY ledger_sequence,horizon_seconds,task_id"
        return tuple(self._task(row) for row in self._connection.execute(sql, parameters))

    def retry_tasks(self, boundary: str, *, missing: bool):
        state_clause = "t.state='MISSING_INPUT'" if missing else "t.state<>'MISSING_INPUT'"
        rows = self._connection.execute(f"""SELECT t.* FROM prospective_capture_retry_v1 r INDEXED BY pce_retry_next
            CROSS JOIN prospective_capture_task_v1 t ON t.task_id=r.task_id
            WHERE r.next_at<=? AND {state_clause}
            ORDER BY t.ledger_sequence,t.horizon_seconds,t.task_id""", (boundary,))
        return tuple(self._task(row) for row in rows)

    @contextmanager
    def retry_updates(self):
        """Persist retry times in bounded groups. An uncommitted group may be retried."""
        batch: list[tuple[str | None, str]] = []

        def flush() -> None:
            if not batch:
                return
            rows = tuple(batch)
            batch.clear()
            db = self._connection
            db.execute("BEGIN IMMEDIATE")
            try:
                db.executemany("UPDATE prospective_capture_retry_v1 SET next_at=? WHERE task_id=?", rows)
                db.execute("COMMIT")
            except BaseException:
                db.execute("ROLLBACK")
                raise

        def schedule(task_id: str, when: str | None) -> None:
            batch.append((when, task_id))
            if len(batch) >= 128:
                flush()

        try:
            yield schedule
        finally:
            flush()

    def fused_cursor(self, boundary: str) -> int:
        cursor, previous = self._connection.execute("""SELECT fused_rowid,fused_boundary
            FROM prospective_capture_cursors_v1 WHERE singleton=1""").fetchone()
        if previous is None or boundary >= previous:
            return cursor
        # Standalone callers can revisit an older boundary. Rebuild future wakeups.
        self._connection.executescript("""BEGIN IMMEDIATE;
            UPDATE prospective_capture_retry_v1 SET next_at='';
            DELETE FROM prospective_capture_future_fused_v1;
            DELETE FROM prospective_capture_pending_price_v1;
            UPDATE prospective_capture_cursors_v1 SET fused_rowid=0,fused_boundary=NULL WHERE singleton=1;
            COMMIT;""")
        return 0

    def watch_price_cursor(self, boundary: str) -> int:
        db = self._connection
        db.execute("""CREATE TABLE IF NOT EXISTS prospective_capture_watch_price_cursor_v1 (
            singleton INTEGER PRIMARY KEY CHECK(singleton=1), price_rowid INTEGER NOT NULL,
            boundary TEXT NOT NULL)""")
        row = db.execute("""SELECT price_rowid,boundary FROM prospective_capture_watch_price_cursor_v1
                            WHERE singleton=1""").fetchone()
        return 0 if row is None or boundary < row[1] else row[0]

    def apply_watch_price_changes(self, rows, boundary: str, *, tolerance_seconds: int) -> None:
        db = self._connection
        db.execute("BEGIN IMMEDIATE")
        try:
            for _, chain, network, address, observed, _ in rows:
                earliest = canonical_utc((parse_utc(observed) - timedelta(seconds=tolerance_seconds)).isoformat())
                db.execute(f"""UPDATE prospective_capture_retry_v1 SET next_at=''
                    WHERE task_id IN (SELECT task_id FROM prospective_capture_task_v1
                        WHERE chain=? AND network=? AND token_address=? AND state IN ({RETRY_STATES})
                          AND target_at_utc BETWEEN ? AND ?)""",
                    (chain, network, address, earliest, observed))
            db.execute("""INSERT INTO prospective_capture_watch_price_cursor_v1 VALUES(1,?,?)
                ON CONFLICT(singleton) DO UPDATE SET price_rowid=excluded.price_rowid,boundary=excluded.boundary""",
                (rows[-1][0], boundary))
            db.execute("COMMIT")
        except BaseException:
            db.execute("ROLLBACK")
            raise

    def apply_fused_changes(self, rows, boundary: str, *, tolerance: tuple[int, int],
                            chain_names: dict[str, tuple[str, ...]]) -> None:
        db = self._connection
        db.execute("BEGIN IMMEDIATE")
        try:
            day = db.execute("SELECT julianday(?)", (boundary,)).fetchone()[0]
            ready = db.execute("""DELETE FROM prospective_capture_future_fused_v1
                WHERE fused_day<=? RETURNING token_address,chain,fused_day""", (day,)).fetchall()
            ready.extend(db.execute("""DELETE FROM prospective_capture_pending_price_v1 WHERE available_at<=?
                RETURNING token_address,chain,observed_day""", (boundary,)))
            for rowid, token, chain, fused_day, available in rows:
                if fused_day is None:
                    continue
                available = canonical_utc(available)
                if available > boundary:
                    db.execute("INSERT OR REPLACE INTO prospective_capture_pending_price_v1 VALUES(?,?,?,?,?)",
                               (rowid, token, chain, fused_day, available))
                else:
                    ready.append((token, chain, fused_day))
            for token, source_chain, fused_day in set(map(tuple, ready)):
                chains = chain_names.get(source_chain)
                if chains is None:
                    continue
                chain_binds = ",".join("?" for _ in chains)
                for column, seconds in zip(("decision_evaluated_at_utc", "target_at_utc"), tolerance):
                    db.execute(f"""UPDATE prospective_capture_retry_v1 SET next_at=''
                         WHERE task_id IN (SELECT task_id FROM prospective_capture_task_v1
                             WHERE token_address=? AND state IN ({RETRY_STATES}) AND chain IN ({chain_binds})
                               AND julianday({column}) BETWEEN ? AND ?
                               AND julianday({column},?)>=?)""",
                               (token, *chains, fused_day - (seconds + 1) / 86400, fused_day,
                                f"+{seconds} seconds", fused_day))
            db.execute("""UPDATE prospective_capture_cursors_v1
                SET fused_rowid=COALESCE(?,fused_rowid),fused_boundary=? WHERE singleton=1""",
                       (rows[-1][0] if rows else None, boundary))
            db.execute("COMMIT")
        except BaseException:
            db.execute("ROLLBACK")
            raise

    @property
    def observation_cursor(self) -> int:
        return self._connection.execute("""SELECT observation_sequence
            FROM prospective_capture_cursors_v1 WHERE singleton=1""").fetchone()[0]

    def save_observation_cursor(self, sequence: int) -> None:
        self._connection.execute("""UPDATE prospective_capture_cursors_v1 SET observation_sequence=?
            WHERE singleton=1 AND observation_sequence<?""", (sequence, sequence))

    def task_for_outcome(self, ledger_entry_id: str, horizon_seconds: int):
        row = self._connection.execute("""SELECT * FROM prospective_capture_task_v1
            WHERE ledger_entry_id=? AND horizon_seconds=?""", (ledger_entry_id, horizon_seconds)).fetchone()
        return None if row is None else self._task(row)

    @property
    def transition_head(self) -> int:
        return self._connection.execute("SELECT COALESCE(MAX(transition_sequence),0) FROM "
                                        "prospective_capture_transition_v1").fetchone()[0]

    def summary_tasks(self):
        return self._connection.execute("""SELECT horizon_seconds,token_address,ledger_entry_id,
            analytical_decision,risk_decision,decision_evaluated_at_utc,state,observation_id
            FROM prospective_capture_task_v1""")

    def summary_transitions_after(self, sequence: int, boundary: str):
        return self._connection.execute("""SELECT c.transition_sequence,c.from_state,c.to_state,c.observation_id,
            (SELECT p.observation_id FROM prospective_capture_transition_v1 p
                WHERE p.task_id=c.task_id AND p.transition_sequence<c.transition_sequence
                ORDER BY p.transition_sequence DESC LIMIT 1) AS previous_observation_id,
            t.horizon_seconds,t.token_address,t.ledger_entry_id,t.analytical_decision,t.risk_decision,
            t.decision_evaluated_at_utc,t.target_at_utc,t.target_at_utc<=? AS exact_due,
            julianday(t.target_at_utc)<=julianday(?) AS rounded_due
            FROM prospective_capture_transition_v1 c JOIN prospective_capture_task_v1 t ON t.task_id=c.task_id
            WHERE c.transition_sequence>? ORDER BY c.transition_sequence""", (boundary, boundary, sequence))

    def due_between(self, lower: str | None, upper: str, *, rounded: bool) -> dict[int, int]:
        column, bind = (("julianday(target_at_utc)", "julianday(?)") if rounded else ("target_at_utc", "?"))
        clause, params = ("", (upper,)) if lower is None else (f"AND {column}>{bind}", (upper, lower))
        return dict(self._connection.execute(f"""SELECT horizon_seconds,COUNT(*) FROM prospective_capture_task_v1
            WHERE {column}<={bind} {clause} GROUP BY horizon_seconds""", params))

    def oldest_due_age(self, boundary: str) -> float:
        row = self._connection.execute("""SELECT target_at_utc FROM prospective_capture_task_v1
            WHERE state NOT IN ('DATASET_RECORDED','FAILED') ORDER BY target_at_utc LIMIT 1""").fetchone()
        return max(0.0, (parse_utc(boundary) - parse_utc(row[0])).total_seconds()) if row else 0.0

    def set_state(
        self, task_id: str, state: ProspectiveCaptureStateV1, *,
        now_utc: str, reason_code: str, observation_id: str | None = None,
        dataset_build_id: str | None = None, error_code: str | None = None,
        increment_attempt: bool = False,
    ) -> bool:
        now = canonical_utc(now_utc)
        self._connection.execute("BEGIN IMMEDIATE")
        try:
            row = self._connection.execute(
                "SELECT * FROM prospective_capture_task_v1 WHERE task_id=?", (task_id,),
            ).fetchone()
            if row is None:
                raise ValueError("capture task is missing")
            old = ProspectiveCaptureStateV1(row["state"])
            final_observation = observation_id if observation_id is not None else row["observation_id"]
            final_dataset = dataset_build_id if dataset_build_id is not None else row["dataset_build_id"]
            changed = (
                old is not state or final_observation != row["observation_id"]
                or final_dataset != row["dataset_build_id"]
                or error_code != row["last_error_code"] or increment_attempt
            )
            if not changed:
                self._connection.execute("COMMIT")
                return False
            self._connection.execute(
                """UPDATE prospective_capture_task_v1 SET
                       state=?,observation_id=?,dataset_build_id=?,last_error_code=?,
                       attempt_count=attempt_count+?,updated_at_utc=? WHERE task_id=?""",
                (
                    state.value, final_observation, final_dataset, error_code,
                    1 if increment_attempt else 0, now, task_id,
                ),
            )
            self._connection.execute(
                """INSERT INTO prospective_capture_transition_v1(
                       task_id,from_state,to_state,reason_code,transitioned_at_utc,
                       observation_id,dataset_build_id) VALUES(?,?,?,?,?,?,?)""",
                (
                    task_id, old.value, state.value, reason_code, now,
                    final_observation, final_dataset,
                ),
            )
            self._connection.execute("COMMIT")
            return True
        except BaseException:
            if self._connection.in_transaction:
                self._connection.execute("ROLLBACK")
            raise

    def ready_tasks(self, *, limit: int) -> tuple[ProspectiveCaptureTaskV1, ...]:
        if type(limit) is not int or limit < 1:
            raise ValueError("ready task limit must be positive")
        rows = self._connection.execute(
            """SELECT * FROM prospective_capture_task_v1
               WHERE state='OBSERVABLE'
               ORDER BY target_at_utc,ledger_sequence,horizon_seconds,task_id"""
        ).fetchall()
        grouped: dict[str, list[sqlite3.Row]] = {}
        for row in rows:
            grouped.setdefault(row["token_address"], []).append(row)
        if not grouped:
            return ()
        tokens = sorted(grouped)
        last = self._meta()["last_scheduled_token"]
        if last in tokens:
            offset = tokens.index(last) + 1
            tokens = tokens[offset:] + tokens[:offset]
        chosen: list[sqlite3.Row] = []
        depth = 0
        while len(chosen) < limit:
            progressed = False
            for token in tokens:
                if depth < len(grouped[token]) and len(chosen) < limit:
                    chosen.append(grouped[token][depth])
                    progressed = True
            if not progressed:
                break
            depth += 1
        return tuple(self._task(row) for row in chosen)

    def note_scheduled_token(self, token_address: str) -> None:
        self._connection.execute(
            "UPDATE prospective_capture_meta_v1 SET last_scheduled_token=? WHERE singleton=1",
            (token_address,),
        )

    @property
    def pending_count(self) -> int:
        return int(self._connection.execute(
            """SELECT COUNT(*) FROM prospective_capture_task_v1
               WHERE state IN ('DISCOVERED','WAITING_REFERENCE','WAITING_HORIZON',
                               'OBSERVABLE','OUTCOME_RECORDED')"""
        ).fetchone()[0])

    @property
    def scheduler_pending_count(self) -> int:
        """Tasks still occupying scheduler capacity.

        Unlike ``pending_count`` this excludes ``OUTCOME_RECORDED``: a recorded
        outcome needs no further scheduling work, and it only leaves the
        ``pending_count`` set via ``register_dataset_build`` (disabled during
        campaigns), so counting it would exhaust discovery capacity forever.
        """
        return int(self._connection.execute(
            """SELECT COUNT(*) FROM prospective_capture_task_v1
               WHERE state IN ('DISCOVERED','WAITING_REFERENCE','WAITING_HORIZON',
                               'OBSERVABLE')"""
        ).fetchone()[0])

    def close_task_counts(self, boundary: str) -> dict[str, int]:
        """Classify the durable scheduler after a completed fixed-boundary cycle."""
        rows = self._connection.execute("""
            SELECT CASE
                WHEN t.state='FAILED' THEN 'failed'
                WHEN t.state IN ('MISSING_INPUT','OUTCOME_RECORDED','DATASET_RECORDED')
                    AND t.observation_id IS NOT NULL THEN 'terminal'
                WHEN t.state IN ('DISCOVERED','WAITING_REFERENCE','WAITING_HORIZON')
                    AND r.next_at>? THEN
                    CASE WHEN t.target_at_utc>? THEN 'future_horizons'
                         ELSE 'open_evidence_windows' END
                ELSE 'due'
            END AS disposition, COUNT(*)
            FROM prospective_capture_task_v1 t
            LEFT JOIN prospective_capture_retry_v1 r ON r.task_id=t.task_id
            GROUP BY disposition
        """, (boundary, boundary))
        return dict.fromkeys(("failed", "terminal", "future_horizons",
                              "open_evidence_windows", "due"), 0) | dict(rows)

    def register_dataset_build(
        self, *, build_id: str, root: str, dataset_digest: str,
        row_count: int, observation_count: int, created_at_utc: str,
        _failpoint: str | None = None,
    ) -> int:
        now = canonical_utc(created_at_utc)
        self._connection.execute("BEGIN IMMEDIATE")
        try:
            number = self.next_dataset_build_number
            if _failpoint == "BEFORE_FINAL_STATE_COMMIT":
                raise ProspectiveCaptureCrashInjectionV1(_failpoint)
            self._connection.execute(
                """INSERT OR IGNORE INTO prospective_capture_dataset_build_v1(
                       build_number,build_id,root,dataset_digest,row_count,
                       observation_count,created_at_utc) VALUES(?,?,?,?,?,?,?)""",
                (number, build_id, root, dataset_digest, row_count, observation_count, now),
            )
            build = self._connection.execute(
                """SELECT * FROM prospective_capture_dataset_build_v1
                   WHERE build_number=?""",
                (number,),
            ).fetchone()
            if build is None or tuple(build[name] for name in (
                "build_id", "root", "dataset_digest", "row_count", "observation_count",
            )) != (build_id, root, dataset_digest, row_count, observation_count):
                raise ValueError("capture dataset build identity contradiction")
            transitioning = self._connection.execute(
                """SELECT task_id,state,observation_id
                   FROM prospective_capture_task_v1
                   WHERE observation_id IS NOT NULL
                     AND state IN ('OUTCOME_RECORDED','MISSING_INPUT')"""
            ).fetchall()
            self._connection.execute(
                """UPDATE prospective_capture_task_v1 SET
                       state=CASE WHEN state='OUTCOME_RECORDED'
                                  THEN 'DATASET_RECORDED' ELSE state END,
                       dataset_build_id=?,updated_at_utc=?
                   WHERE observation_id IS NOT NULL
                     AND state IN ('OUTCOME_RECORDED','MISSING_INPUT')""",
                (build_id, now),
            )
            for task in transitioning:
                to_state = (
                    "DATASET_RECORDED"
                    if task["state"] == "OUTCOME_RECORDED" else "MISSING_INPUT"
                )
                self._connection.execute(
                    """INSERT INTO prospective_capture_transition_v1(
                           task_id,from_state,to_state,reason_code,
                           transitioned_at_utc,observation_id,dataset_build_id
                       ) VALUES(?,?,?,?,?,?,?)""",
                    (
                        task["task_id"], task["state"], to_state,
                        "DATASET_BUILD_RECORDED", now, task["observation_id"], build_id,
                    ),
                )
            self._connection.execute(
                """UPDATE prospective_capture_meta_v1 SET
                       last_dataset_observation_count=?,dataset_build_number=?
                   WHERE singleton=1""",
                (observation_count, number),
            )
            self._connection.execute("COMMIT")
            return number
        except BaseException:
            if self._connection.in_transaction:
                self._connection.execute("ROLLBACK")
            raise

    def last_dataset_build_at_utc(self) -> str | None:
        row = self._connection.execute(
            "SELECT created_at_utc FROM prospective_capture_dataset_build_v1 "
            "ORDER BY build_number DESC LIMIT 1"
        ).fetchone()
        return None if row is None else str(row[0])

    def dataset_builds(self) -> tuple[dict[str, Any], ...]:
        return tuple(dict(row) for row in self._connection.execute(
            "SELECT * FROM prospective_capture_dataset_build_v1 ORDER BY build_number"
        ))

    def append_telemetry(
        self, *, cycle: int, recorded_at_utc: str, payload: dict[str, Any],
    ) -> None:
        serialized = json.dumps(
            payload, sort_keys=True, separators=(",", ":"), allow_nan=False,
        )
        existing = self._connection.execute(
            "SELECT payload_json FROM prospective_capture_telemetry_v1 WHERE cycle=?",
            (cycle,),
        ).fetchone()
        if existing is not None and existing[0] != serialized:
            raise ValueError("capture telemetry cycle contradiction")
        self._connection.execute(
            """INSERT OR IGNORE INTO prospective_capture_telemetry_v1(
                   cycle,recorded_at_utc,payload_json) VALUES(?,?,?)""",
            (cycle, canonical_utc(recorded_at_utc), serialized),
        )

    def telemetry(self, *, limit: int | None = None) -> tuple[dict[str, Any], ...]:
        if limit is None:
            rows = self._connection.execute("SELECT payload_json FROM prospective_capture_telemetry_v1 ORDER BY cycle")
        else:
            rows = reversed(self._connection.execute("""SELECT payload_json FROM prospective_capture_telemetry_v1
                ORDER BY cycle DESC LIMIT ?""", (limit,)).fetchall())
        return tuple(json.loads(row[0]) for row in rows)

    def emit_warning(
        self, *, cycle: int, code: str, emitted_at_utc: str,
        detail: dict[str, Any], cooldown_cycles: int,
    ) -> bool:
        latest = self._connection.execute(
            """SELECT cycle FROM prospective_capture_warning_v1
               WHERE code=? ORDER BY cycle DESC LIMIT 1""",
            (code,),
        ).fetchone()
        if latest is not None and cycle - int(latest[0]) < cooldown_cycles:
            return False
        self._connection.execute(
            """INSERT INTO prospective_capture_warning_v1(
                   cycle,code,emitted_at_utc,detail_json) VALUES(?,?,?,?)""",
            (
                cycle, code, canonical_utc(emitted_at_utc),
                json.dumps(detail, sort_keys=True, separators=(",", ":"), allow_nan=False),
            ),
        )
        return True

    def warnings(self) -> tuple[dict[str, Any], ...]:
        return tuple({
            **dict(row), "detail": json.loads(row["detail_json"]),
        } for row in self._connection.execute(
            "SELECT * FROM prospective_capture_warning_v1 ORDER BY warning_sequence"
        ))

    def stats(self, *, boundary_utc: str) -> dict[str, Any]:
        boundary = canonical_utc(boundary_utc)
        states = {
            str(row[0]): int(row[1]) for row in self._connection.execute(
                "SELECT state,COUNT(*) FROM prospective_capture_task_v1 GROUP BY state"
            )
        }
        horizon_rows = self._connection.execute(
            """SELECT horizon_seconds,
                      COUNT(*) AS scheduled,
                      SUM(CASE WHEN julianday(target_at_utc)<=julianday(?) THEN 1 ELSE 0 END) AS due,
                      SUM(CASE WHEN state IN ('OUTCOME_RECORDED','DATASET_RECORDED') THEN 1 ELSE 0 END) AS recorded,
                      SUM(CASE WHEN state='MISSING_INPUT' THEN 1 ELSE 0 END) AS missing
               FROM prospective_capture_task_v1
               GROUP BY horizon_seconds ORDER BY horizon_seconds""",
            (boundary,),
        ).fetchall()
        by_horizon = {
            str(row[0]): {
                "scheduled": int(row[1]), "due": int(row[2] or 0),
                "recorded": int(row[3] or 0), "missing": int(row[4] or 0),
            }
            for row in horizon_rows
        }
        due_rows = self._connection.execute(
            """SELECT target_at_utc FROM prospective_capture_task_v1
               WHERE julianday(target_at_utc)<=julianday(?)
                 AND state NOT IN ('DATASET_RECORDED','FAILED')""",
            (boundary,),
        ).fetchall()
        oldest_due = max((
            max(0.0, (parse_utc(boundary) - parse_utc(row[0])).total_seconds())
            for row in due_rows
        ), default=0.0)
        return {
            "decisions_discovered": int(self._connection.execute(
                "SELECT COUNT(DISTINCT ledger_entry_id) FROM prospective_capture_task_v1"
            ).fetchone()[0]),
            "horizons_scheduled": sum(states.values()),
            "counts_by_state": dict(sorted(states.items())),
            "by_horizon": by_horizon,
            "scheduler_backlog": self.pending_count,
            "oldest_due_age_seconds": oldest_due,
            "cursor_sequence": self.cursor_sequence,
            "dataset_builds": len(self.dataset_builds()),
        }

    def close(self) -> None:
        self._connection.close()

    def __enter__(self) -> "ProspectiveCaptureStateStoreV1":
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()


__all__ = [
    "PROSPECTIVE_CAPTURE_STORE_SCHEMA_V1", "ProspectiveCaptureCrashInjectionV1",
    "ProspectiveCaptureStateStoreV1", "ProspectiveCaptureTaskV1",
]
