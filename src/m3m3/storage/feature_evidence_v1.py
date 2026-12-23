"""Append-only feature evidence, acquisition attempts and provider health."""
from __future__ import annotations

import json
import os
from pathlib import Path
import sqlite3
import threading
import time
from contextlib import contextmanager
from typing import Any, Callable, Mapping

from m3m3.events.feature_evidence_v1 import (
    FeatureEvidenceSnapshotV1, canonical_json,
)


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS feature_evidence_snapshot_v1(
    snapshot_id TEXT PRIMARY KEY,
    acquisition_id TEXT NOT NULL,
    component_name TEXT NOT NULL,
    chain TEXT NOT NULL,
    network TEXT NOT NULL,
    token_address TEXT NOT NULL,
    evaluated_at_utc TEXT NOT NULL,
    observed_at_utc TEXT NOT NULL,
    materialized_at_utc TEXT NOT NULL,
    source_cutoff_utc TEXT NOT NULL,
    source TEXT NOT NULL,
    provider TEXT NOT NULL,
    source_identity TEXT NOT NULL,
    availability TEXT NOT NULL,
    quality REAL NOT NULL,
    payload_json TEXT NOT NULL,
    schema_version TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS fes_component_token_time
  ON feature_evidence_snapshot_v1(component_name,chain,network,token_address,evaluated_at_utc,snapshot_id);
CREATE UNIQUE INDEX IF NOT EXISTS fes_exact_source
  ON feature_evidence_snapshot_v1(component_name,chain,network,token_address,source_identity,availability);
CREATE INDEX IF NOT EXISTS fes_final_materialized_at
  ON feature_evidence_snapshot_v1(materialized_at_utc,snapshot_id) WHERE availability!='PENDING';
CREATE INDEX IF NOT EXISTS fes_final_component_times
  ON feature_evidence_snapshot_v1(component_name,availability,materialized_at_utc,evaluated_at_utc)
  WHERE availability!='PENDING';
CREATE TRIGGER IF NOT EXISTS fes_no_update BEFORE UPDATE ON feature_evidence_snapshot_v1
BEGIN SELECT RAISE(ABORT,'feature evidence is append-only'); END;
CREATE TRIGGER IF NOT EXISTS fes_no_delete BEFORE DELETE ON feature_evidence_snapshot_v1
BEGIN SELECT RAISE(ABORT,'feature evidence is append-only'); END;

CREATE TABLE IF NOT EXISTS feature_evidence_provider_health_v1(
    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    provider_name TEXT NOT NULL,
    observed_at_utc TEXT NOT NULL,
    status_json TEXT NOT NULL,
    status_digest TEXT NOT NULL,
    UNIQUE(provider_name,observed_at_utc,status_digest)
);
CREATE TRIGGER IF NOT EXISTS feph_no_update BEFORE UPDATE ON feature_evidence_provider_health_v1
BEGIN SELECT RAISE(ABORT,'provider health is append-only'); END;
CREATE TRIGGER IF NOT EXISTS feph_no_delete BEFORE DELETE ON feature_evidence_provider_health_v1
BEGIN SELECT RAISE(ABORT,'provider health is append-only'); END;

CREATE TABLE IF NOT EXISTS feature_evidence_acquisition_plan_v1(
    acquisition_id TEXT PRIMARY KEY,
    created_at_utc TEXT NOT NULL,
    trigger_reason TEXT NOT NULL,
    queue_ordinal INTEGER NOT NULL,
    policy_digest TEXT NOT NULL,
    plan_json TEXT NOT NULL,
    plan_digest TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS feap_created_at
  ON feature_evidence_acquisition_plan_v1(created_at_utc,acquisition_id);
CREATE TRIGGER IF NOT EXISTS feap_no_update BEFORE UPDATE ON feature_evidence_acquisition_plan_v1
BEGIN SELECT RAISE(ABORT,'feature evidence plan is append-only'); END;
CREATE TRIGGER IF NOT EXISTS feap_no_delete BEFORE DELETE ON feature_evidence_acquisition_plan_v1
BEGIN SELECT RAISE(ABORT,'feature evidence plan is append-only'); END;
"""


FEATURE_EVIDENCE_BUSY_TIMEOUT_MS = 30_000

LATEST_PROVIDER_HEALTH_SQL = """
    SELECT p.provider_name,p.status_json
      FROM (SELECT MAX(sequence) sequence FROM feature_evidence_provider_health_v1
            GROUP BY provider_name) latest
      JOIN feature_evidence_provider_health_v1 p USING (sequence)
     ORDER BY p.provider_name
"""

UNRESOLVED_PENDING_SQL = """SELECT COUNT(*) FROM feature_evidence_snapshot_v1 p
    WHERE p.availability='PENDING' AND NOT EXISTS(
      SELECT 1 FROM feature_evidence_snapshot_v1 f
       WHERE f.acquisition_id=p.acquisition_id AND f.component_name=p.component_name
         AND f.availability<>'PENDING')"""


def unresolved_pending_count_v1(connection: sqlite3.Connection, *, full_audit: bool = False) -> int | None:
    if not full_audit and connection.execute("""SELECT 1 FROM sqlite_schema
        WHERE name='feature_evidence_pending_count_v1' AND type='table'""").fetchone():
        row = connection.execute("""SELECT unresolved FROM feature_evidence_pending_count_v1
            WHERE singleton=1""").fetchone()
        return row[0] if row is not None and type(row[0]) is int and row[0] >= 0 else None
    return int(connection.execute(UNRESOLVED_PENDING_SQL).fetchone()[0])


def _refresh_pending_group(row: str) -> str:
    key = f"acquisition_id={row}.acquisition_id AND component_name={row}.component_name"
    return f"""
    UPDATE feature_evidence_pending_count_v1 SET unresolved=unresolved-COALESCE((
        SELECT pending FROM feature_evidence_pending_group_v1 WHERE {key}),0);
    DELETE FROM feature_evidence_pending_group_v1 WHERE {key};
    INSERT INTO feature_evidence_pending_group_v1
        SELECT {row}.acquisition_id,{row}.component_name,COUNT(*)
          FROM feature_evidence_snapshot_v1 WHERE {key} AND availability='PENDING'
        HAVING COUNT(*)>0 AND NOT EXISTS(
            SELECT 1 FROM feature_evidence_snapshot_v1 WHERE {key} AND availability<>'PENDING');
    UPDATE feature_evidence_pending_count_v1 SET unresolved=unresolved+COALESCE((
        SELECT pending FROM feature_evidence_pending_group_v1 WHERE {key}),0);
    """


def migrate_pending_count_v1(connection: sqlite3.Connection) -> None:
    """Backfill and install the write-side count in one SQLite transaction."""
    if connection.execute("""SELECT 1 FROM sqlite_schema
        WHERE name='feature_evidence_pending_count_v1' AND type='table'""").fetchone():
        return
    connection.executescript(f"""
        BEGIN IMMEDIATE;
        CREATE INDEX IF NOT EXISTS fes_acquisition_component_availability
          ON feature_evidence_snapshot_v1(acquisition_id,component_name,availability);
        CREATE TABLE IF NOT EXISTS feature_evidence_pending_group_v1(
            acquisition_id TEXT NOT NULL, component_name TEXT NOT NULL, pending INTEGER NOT NULL,
            PRIMARY KEY(acquisition_id,component_name)
        ) WITHOUT ROWID;
        CREATE TABLE IF NOT EXISTS feature_evidence_pending_count_v1(
            singleton INTEGER PRIMARY KEY CHECK(singleton=1), unresolved INTEGER NOT NULL
        );
        INSERT INTO feature_evidence_pending_group_v1
            SELECT p.acquisition_id,p.component_name,COUNT(*) FROM feature_evidence_snapshot_v1 p
             WHERE p.availability='PENDING' AND NOT EXISTS(
                 SELECT 1 FROM feature_evidence_snapshot_v1 f WHERE f.acquisition_id=p.acquisition_id
                   AND f.component_name=p.component_name AND f.availability<>'PENDING')
               AND NOT EXISTS(SELECT 1 FROM feature_evidence_pending_count_v1 WHERE singleton=1)
             GROUP BY p.acquisition_id,p.component_name;
        INSERT OR IGNORE INTO feature_evidence_pending_count_v1
            SELECT 1,COALESCE(SUM(pending),0) FROM feature_evidence_pending_group_v1;
        CREATE TRIGGER IF NOT EXISTS fes_pending_insert AFTER INSERT ON feature_evidence_snapshot_v1
        BEGIN {_refresh_pending_group('NEW')} END;
        CREATE TRIGGER IF NOT EXISTS fes_pending_delete AFTER DELETE ON feature_evidence_snapshot_v1
        BEGIN {_refresh_pending_group('OLD')} END;
        CREATE TRIGGER IF NOT EXISTS fes_pending_update
          AFTER UPDATE OF acquisition_id,component_name,availability ON feature_evidence_snapshot_v1
        BEGIN {_refresh_pending_group('OLD')} {_refresh_pending_group('NEW')} END;
        COMMIT;
    """)


class FeatureEvidenceLockErrorV1(sqlite3.OperationalError):
    """Bounded, actionable failure for exhausted SQLite contention."""

    def __init__(self, diagnostics: Mapping[str, Any]):
        self.diagnostics = dict(diagnostics)
        super().__init__(
            "FEATURE_EVIDENCE_SQLITE_CONTENTION:"
            + canonical_json(self.diagnostics)
        )


def _history_binding_schema(db):
    return {row[0] for row in db.execute("""SELECT name FROM sqlite_schema
        WHERE name IN ('feature_evidence_history_binding_v1','fehb_record_position')""")}


def _migrate_history_binding_positions(db):
    schema = _history_binding_schema(db)
    if "feature_evidence_history_binding_v1" not in schema or "fehb_record_position" in schema:
        return
    with db:
        db.execute("BEGIN IMMEDIATE")
        if "fehb_record_position" in _history_binding_schema(db):
            return
        db.execute("ALTER TABLE feature_evidence_history_binding_v1 ADD COLUMN snapshot_position INTEGER")
        db.execute("""UPDATE feature_evidence_history_binding_v1 AS b
            SET snapshot_position=(SELECT rowid FROM feature_evidence_snapshot_v1 WHERE snapshot_id=b.snapshot_id)""")
        db.execute("""CREATE INDEX fehb_record_position
            ON feature_evidence_history_binding_v1(record_id,snapshot_position)""")


def acquisition_history_parent_v1(db, record):
    """Find the final that first bound an acquired history record."""
    schema = _history_binding_schema(db)
    if "feature_evidence_history_binding_v1" not in schema:
        return None
    # The writer installs the index before V1 intake opens its read connection.
    # Sealed V1 campaigns replay under their recorded code head.
    if "fehb_record_position" not in schema:
        raise ValueError("EVIDENCE_HISTORY_BINDING_INDEX_REQUIRED")
    fused = "fused_projection" in record.payload or record.source_name.startswith("canonical_fused_")
    parent = db.execute(
        """SELECT s.evaluated_at_utc,
                  CASE WHEN ? THEN json_extract(p.plan_json,'$.candidate.source_identity') END AS market_id
           FROM (SELECT snapshot_id,snapshot_position
                 FROM feature_evidence_history_binding_v1 INDEXED BY fehb_record_position
                 WHERE record_id=? ORDER BY snapshot_position LIMIT 1) b
           JOIN feature_evidence_snapshot_v1 s ON s.rowid=b.snapshot_position AND s.snapshot_id=b.snapshot_id
           JOIN feature_evidence_acquisition_plan_v1 p ON p.acquisition_id=s.acquisition_id
           WHERE s.component_name=? AND s.chain=? AND s.network=?
                 AND s.token_address=? AND s.source=? AND s.observed_at_utc=?
                 AND s.availability IN ('AVAILABLE','PARTIAL')
                 AND NOT EXISTS (SELECT 1 FROM json_each(s.payload_json,'$.reason_codes')
                                 WHERE value IN ('POST_T_UNSAFE','NOT_SAFE_FOR_DECISION_AT_T'))""",
        (fused, record.record_id, record.component, record.chain, record.network, record.token_address,
         record.source_name, record.observed_at_utc),
    ).fetchone()
    if parent is not None and fused and (not isinstance(parent["market_id"], str) or not parent["market_id"]):
        raise ValueError("EVIDENCE_ACQUISITION_MARKET_PARENT")
    return parent


class FeatureEvidenceStoreV1:
    def __init__(
        self, path: str | Path, *,
        busy_timeout_ms: int = FEATURE_EVIDENCE_BUSY_TIMEOUT_MS,
    ):
        if type(busy_timeout_ms) is not int or not 1 <= busy_timeout_ms <= 60_000:
            raise ValueError("feature evidence busy timeout must be 1..60000 ms")
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.busy_timeout_ms = busy_timeout_ms
        self._owner_pid = os.getpid()
        self._owner_thread_id = threading.get_ident()
        self._connection = sqlite3.connect(
            str(self.path), timeout=busy_timeout_ms / 1000.0,
        )
        self._connection.row_factory = sqlite3.Row
        self._summary_snapshot_head = 0
        self._summary_counts: dict[str, dict[str, int]] = {}
        self._summary_health_head = 0
        self._summary_health: dict[str, str] = {}
        self._plan_head = self._plan_count = 0
        self._connection.execute(f"PRAGMA busy_timeout={busy_timeout_ms}")
        journal_mode = str(
            self._connection.execute("PRAGMA journal_mode=WAL").fetchone()[0]
        ).lower()
        if journal_mode != "wal":
            self._connection.close()
            raise RuntimeError(f"feature evidence WAL unavailable:{journal_mode}")
        self._connection.execute("PRAGMA synchronous=FULL")
        self._connection.executescript(SCHEMA_SQL)
        try:
            migrate_pending_count_v1(self._connection)
            _migrate_history_binding_positions(self._connection)
        except sqlite3.Error:
            self._connection.close()
            raise

    def _assert_owner(self) -> None:
        if (
            os.getpid() != self._owner_pid
            or threading.get_ident() != self._owner_thread_id
        ):
            raise RuntimeError("feature evidence SQLite owner mismatch")

    def admitted_token_watch(self, queues, **options):
        # The optional watcher borrows this manager-thread writer. The store
        # owns the connection and seals both sets of evidence at close.
        from m3m3.market_watch.admitted_runner_v1 import AdmittedTokenWatchV1

        self._assert_owner()
        return AdmittedTokenWatchV1(self._connection, queues, **options)

    @contextmanager
    def _write_transaction(self, operation: str):
        self._assert_owner()
        started = time.monotonic()
        try:
            with self._connection:
                yield
        except sqlite3.OperationalError as exc:
            error_name = getattr(exc, "sqlite_errorname", None)
            locked = any(marker in str(exc).lower() for marker in (
                "database is locked", "database table is locked",
            ))
            if error_name not in {"SQLITE_BUSY", "SQLITE_LOCKED"} and not locked:
                raise
            raise FeatureEvidenceLockErrorV1({
                "busy_timeout_ms": self.busy_timeout_ms,
                "database_path": self.path.resolve().as_posix(),
                "elapsed_seconds": round(time.monotonic() - started, 6),
                "in_transaction_after_rollback": self._connection.in_transaction,
                "journal_mode": "wal",
                "operation": operation,
                "sqlite_errorcode": getattr(exc, "sqlite_errorcode", None),
                "sqlite_errorname": error_name,
                "writer_owner_pid": self._owner_pid,
                "writer_owner_thread_id": self._owner_thread_id,
            }) from exc

    def append(self, snapshot: FeatureEvidenceSnapshotV1, *, history_record_id: str | None = None) -> str:
        if not isinstance(snapshot, FeatureEvidenceSnapshotV1):
            raise ValueError("validated feature evidence snapshot required")
        payload = canonical_json(snapshot.to_dict())
        with self._write_transaction("append_snapshot"):
            previous = self._connection.execute(
                "SELECT payload_json FROM feature_evidence_snapshot_v1 WHERE snapshot_id=?",
                (snapshot.snapshot_id,),
            ).fetchone()
            if previous is not None:
                if previous["payload_json"] != payload:
                    raise sqlite3.IntegrityError("contradictory feature evidence identity")
                if history_record_id is not None:
                    self._bind_history(snapshot.snapshot_id, history_record_id)
                return snapshot.snapshot_id
            self._connection.execute(
                """INSERT INTO feature_evidence_snapshot_v1(
                    snapshot_id,acquisition_id,component_name,chain,network,token_address,
                    evaluated_at_utc,observed_at_utc,materialized_at_utc,source_cutoff_utc,
                    source,provider,source_identity,availability,quality,payload_json,schema_version
                ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    snapshot.snapshot_id, snapshot.acquisition_id, snapshot.component_name,
                    snapshot.chain, snapshot.network, snapshot.token_address,
                    snapshot.evaluated_at_utc, snapshot.observed_at_utc,
                    snapshot.materialized_at_utc, snapshot.source_cutoff_utc,
                    snapshot.source, snapshot.provider, snapshot.source_identity,
                    snapshot.availability, snapshot.quality, payload, snapshot.schema_version,
                ),
            )
            if history_record_id is not None:
                self._bind_history(snapshot.snapshot_id, history_record_id)
        return snapshot.snapshot_id

    def _bind_history(self, snapshot_id: str, record_id: str) -> None:
        if not self._connection.in_transaction:
            self._connection.execute("BEGIN IMMEDIATE")
        self._connection.execute("""CREATE TABLE IF NOT EXISTS feature_evidence_history_binding_v1(
            snapshot_id TEXT PRIMARY KEY, record_id TEXT NOT NULL, snapshot_position INTEGER NOT NULL)""")
        self._connection.execute("""CREATE INDEX IF NOT EXISTS fehb_record
            ON feature_evidence_history_binding_v1(record_id,snapshot_id)""")
        self._connection.execute("""CREATE INDEX IF NOT EXISTS fehb_record_position
            ON feature_evidence_history_binding_v1(record_id,snapshot_position)""")
        self._connection.execute("""INSERT OR IGNORE INTO feature_evidence_history_binding_v1
            (snapshot_id,record_id,snapshot_position)
            SELECT snapshot_id,?,rowid FROM feature_evidence_snapshot_v1 WHERE snapshot_id=?""", (record_id, snapshot_id))
        stored = self._connection.execute(
            "SELECT record_id FROM feature_evidence_history_binding_v1 WHERE snapshot_id=?", (snapshot_id,),
        ).fetchone()
        if stored[0] != record_id:
            raise sqlite3.IntegrityError("contradictory feature evidence history binding")

    def append_provider_health(
        self, provider_name: str, observed_at_utc: str, status: Mapping[str, Any],
    ) -> None:
        from m3m3.events.feature_evidence_v1 import digest
        payload = canonical_json(dict(status))
        with self._write_transaction("append_provider_health"):
            self._connection.execute(
                """INSERT OR IGNORE INTO feature_evidence_provider_health_v1(
                    provider_name,observed_at_utc,status_json,status_digest
                ) VALUES(?,?,?,?)""",
                (provider_name, observed_at_utc, payload, digest(dict(status))),
            )

    def append_plan(
        self, *, acquisition_id: str, created_at_utc: str, trigger_reason: str,
        queue_ordinal: int, policy_digest: str, plan: Mapping[str, Any],
    ) -> str:
        from m3m3.events.feature_evidence_v1 import digest
        if not acquisition_id or not trigger_reason or not policy_digest:
            raise ValueError("acquisition plan identity is required")
        if type(queue_ordinal) is not int or queue_ordinal < 0:
            raise ValueError("queue ordinal must be a nonnegative integer")
        payload = canonical_json(dict(plan))
        plan_digest = digest(dict(plan))
        with self._write_transaction("append_plan"):
            previous = self._connection.execute(
                "SELECT plan_json FROM feature_evidence_acquisition_plan_v1 WHERE acquisition_id=?",
                (acquisition_id,),
            ).fetchone()
            if previous is not None:
                if previous["plan_json"] != payload:
                    raise sqlite3.IntegrityError("contradictory acquisition plan identity")
                return plan_digest
            self._connection.execute(
                """INSERT INTO feature_evidence_acquisition_plan_v1(
                    acquisition_id,created_at_utc,trigger_reason,queue_ordinal,
                    policy_digest,plan_json,plan_digest
                ) VALUES(?,?,?,?,?,?,?)""",
                (acquisition_id, created_at_utc, trigger_reason, queue_ordinal,
                 policy_digest, payload, plan_digest),
            )
        return plan_digest

    def snapshots(
        self, *, component_name: str | None = None, token_address: str | None = None,
        check_budget: Callable[[], None] | None = None,
    ) -> tuple[FeatureEvidenceSnapshotV1, ...]:
        clauses: list[str] = []
        values: list[str] = []
        if component_name is not None:
            clauses.append("component_name=?")
            values.append(component_name)
        if token_address is not None:
            clauses.append("token_address=?")
            values.append(token_address)
        where = " WHERE " + " AND ".join(clauses) if clauses else ""
        rows = self._connection.execute(
            "SELECT payload_json FROM feature_evidence_snapshot_v1" + where
            + " ORDER BY evaluated_at_utc,snapshot_id", values,
        )
        snapshots = []
        for index, row in enumerate(rows):
            if check_budget is not None and index % 64 == 0:
                check_budget()
            snapshots.append(FeatureEvidenceSnapshotV1.from_dict(json.loads(row[0])))
        return tuple(snapshots)

    def snapshots_for_acquisition(
        self, acquisition_id: str,
    ) -> tuple[FeatureEvidenceSnapshotV1, ...]:
        rows = self._connection.execute(
            """SELECT payload_json FROM feature_evidence_snapshot_v1
               WHERE acquisition_id=? ORDER BY component_name,availability,snapshot_id""",
            (acquisition_id,),
        )
        return tuple(FeatureEvidenceSnapshotV1.from_dict(json.loads(row[0])) for row in rows)

    def has_snapshot(self, snapshot_id: str) -> bool:
        return self._connection.execute(
            "SELECT 1 FROM feature_evidence_snapshot_v1 WHERE snapshot_id=?", (snapshot_id,),
        ).fetchone() is not None

    def plans(self) -> tuple[dict[str, Any], ...]:
        rows = self._connection.execute(
            """SELECT acquisition_id,created_at_utc,trigger_reason,queue_ordinal,
                      policy_digest,plan_json,plan_digest
                 FROM feature_evidence_acquisition_plan_v1
                ORDER BY queue_ordinal,acquisition_id"""
        )
        return tuple({
            "acquisition_id": row["acquisition_id"],
            "created_at_utc": row["created_at_utc"],
            "trigger_reason": row["trigger_reason"],
            "queue_ordinal": int(row["queue_ordinal"]),
            "policy_digest": row["policy_digest"],
            "plan": json.loads(row["plan_json"]),
            "plan_digest": row["plan_digest"],
        } for row in rows)

    def replay(self, *, check_budget: Callable[[], None] | None = None) -> dict[str, Any]:
        """Replay persisted acquisition evidence without consulting providers."""
        from m3m3.events.feature_evidence_v1 import COMPONENTS, digest
        rows = self.snapshots(check_budget=check_budget)
        grouped: dict[str, dict[str, list[FeatureEvidenceSnapshotV1]]] = {}
        for row in rows:
            grouped.setdefault(row.acquisition_id, {}).setdefault(row.component_name, []).append(row)
        final_rows: list[FeatureEvidenceSnapshotV1] = []
        unresolved: list[dict[str, str]] = []
        duplicate_finals: list[dict[str, str]] = []
        for acquisition_id, components in sorted(grouped.items()):
            if check_budget is not None:
                check_budget()
            for component in sorted(COMPONENTS):
                values = components.get(component, [])
                finals = [row for row in values if row.availability != "PENDING"]
                if not finals:
                    unresolved.append({"acquisition_id": acquisition_id, "component": component})
                elif len(finals) > 1:
                    duplicate_finals.append({"acquisition_id": acquisition_id, "component": component})
                else:
                    final_rows.append(finals[0])
        semantic = [{
            "acquisition_id": row.acquisition_id,
            "component": row.component_name,
            "availability": row.availability,
            "reason_codes": list(row.reason_codes),
            "snapshot_id": row.snapshot_id,
        } for row in sorted(final_rows, key=lambda item: (item.acquisition_id, item.component_name))]
        if check_budget is not None:
            check_budget()
        return {
            "status": "MATCH" if not unresolved and not duplicate_finals else "MISMATCH",
            "acquisition_count": len(grouped),
            "final_snapshot_count": len(final_rows),
            "unresolved_pending": unresolved,
            "duplicate_finals": duplicate_finals,
            "plans": self.plan_count() if check_budget is not None else len(self.plans()),
            "replay_digest": digest(semantic),
        }

    def plan_count(self) -> int:
        """Count new rows since the previous read of this append-only table."""
        count, head = self._connection.execute(
            """SELECT COUNT(*),MAX(rowid) FROM feature_evidence_acquisition_plan_v1
               WHERE rowid>?""", (self._plan_head,),
        ).fetchone()
        if head is not None:
            self._plan_head = head
            self._plan_count += count
        return self._plan_count

    def summary_light(self) -> dict[str, Any]:
        """Summarize append-only deltas, rebuilding from SQLite on reopen."""
        rows = self._connection.execute(
            """SELECT component_name,availability,COUNT(*) count,MAX(rowid) head
               FROM feature_evidence_snapshot_v1
               WHERE rowid>? GROUP BY component_name,availability""",
            (self._summary_snapshot_head,),
        ).fetchall()
        health = self._connection.execute(
            """SELECT p.sequence,p.provider_name,p.status_json
                 FROM (SELECT MAX(sequence) sequence FROM feature_evidence_provider_health_v1
                       WHERE sequence>? GROUP BY provider_name) latest
                 JOIN feature_evidence_provider_health_v1 p USING (sequence)""",
            (self._summary_health_head,),
        ).fetchall()
        for row in rows:
            counts = self._summary_counts.setdefault(row["component_name"], {})
            availability = row["availability"]
            counts[availability] = counts.get(availability, 0) + row["count"]
            self._summary_snapshot_head = max(self._summary_snapshot_head, row["head"])
        for row in health:
            self._summary_health[row["provider_name"]] = row["status_json"]
            self._summary_health_head = max(self._summary_health_head, row["sequence"])
        return {
            "counts": {component: dict(counts) for component, counts in self._summary_counts.items()},
            "providers": [json.loads(payload) for _, payload in sorted(self._summary_health.items())],
        }

    def summary(self, *, deadline: float | None = None) -> dict[str, Any]:
        """Full summary; ``acquisition`` replays (decodes) every snapshot."""
        if deadline is None:
            return {**self.summary_light(), "acquisition": self.replay()}

        def expired():
            return time.monotonic() >= deadline

        def check_budget():
            if expired():
                raise TimeoutError("FEATURE_EVIDENCE_SUMMARY_TIMEOUT")

        self._connection.set_progress_handler(expired, 1024)
        try:
            return {**self.summary_light(), "acquisition": self.replay(check_budget=check_budget)}
        except sqlite3.OperationalError:
            check_budget()
            raise
        finally:
            self._connection.set_progress_handler(None, 0)

    def close(self) -> None:
        self._assert_owner()
        self._connection.close()

    def __enter__(self):
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()


__all__ = [
    "FEATURE_EVIDENCE_BUSY_TIMEOUT_MS", "FeatureEvidenceLockErrorV1",
    "FeatureEvidenceStoreV1",
]
