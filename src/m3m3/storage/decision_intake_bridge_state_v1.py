"""Durable cursors, trigger store, and risk records for V6.8.1a."""
from __future__ import annotations

import json
from pathlib import Path
import sqlite3
from typing import Any, Callable, Iterable

from m3m3.decision.intake_bridge_contract_v1 import (
    INTAKE_BRIDGE_SCHEMA_V1, DecisionIntakeWarningCodeV1,
)
from m3m3.decision.shadow_decision_runtime_contract_v1 import ShadowDecisionTriggerV1
from m3m3.decision.signal_contract_v1 import canonical_digest, canonical_utc
from m3m3.storage.decision_intake_admission_v1 import (
    INITIAL_DIGEST, SCHEMA as ADMISSION_SCHEMA, SOURCE_READ_SCHEMA, admission_meta_v1,
    latest_snapshot_admission_v1, record_admission_v1, snapshot_admission_parent_v1,
)
from m3m3.storage.sqlite_clean_close_marker_v1 import (
    INTEGRITY_CHECK_FULL, INTEGRITY_CHECK_SKIPPED_CLEAN_CLOSE,
    checkpoint_truncate_ok, consume_clean_close_marker_v1,
    write_clean_close_marker_v1,
)


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS decision_intake_meta_v1(
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    schema_version TEXT NOT NULL,
    policy_digest TEXT NOT NULL,
    risk_seed_digest TEXT NOT NULL,
    generation INTEGER NOT NULL,
    cycle INTEGER NOT NULL,
    last_source TEXT
);
CREATE TABLE IF NOT EXISTS decision_intake_processed_source_v1(
    source_name TEXT NOT NULL,
    source_row_id TEXT NOT NULL,
    source_digest TEXT NOT NULL,
    source_event_at_utc TEXT NOT NULL,
    available_at_utc TEXT NOT NULL,
    metadata_json TEXT NOT NULL,
    PRIMARY KEY(source_name,source_row_id)
);
CREATE INDEX IF NOT EXISTS dib_processed_chronology
    ON decision_intake_processed_source_v1(
        available_at_utc,source_name,source_row_id
    );
CREATE TABLE IF NOT EXISTS decision_intake_watermark_v1(
    source_name TEXT PRIMARY KEY,
    last_event_at_utc TEXT,
    last_row_id TEXT,
    bootstrap_complete INTEGER NOT NULL DEFAULT 0
        CHECK(bootstrap_complete IN (0,1))
);
CREATE TABLE IF NOT EXISTS decision_intake_trigger_v1(
    trigger_id TEXT PRIMARY KEY,
    evaluated_at_utc TEXT NOT NULL,
    durable_order INTEGER NOT NULL,
    trigger_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS dib_trigger_order
    ON decision_intake_trigger_v1(evaluated_at_utc,durable_order,trigger_id);
CREATE TABLE IF NOT EXISTS decision_intake_publication_frontier_v1(
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    generation INTEGER NOT NULL,
    durable_trigger_count INTEGER NOT NULL,
    max_evaluated_at_utc TEXT,
    max_durable_order INTEGER,
    max_trigger_kind TEXT,
    max_trigger_id TEXT,
    identity_digest TEXT NOT NULL,
    closed_through_utc TEXT NOT NULL,
    producer_closed_at_utc TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS decision_intake_publication_closed_trigger_v1(
    trigger_id TEXT PRIMARY KEY REFERENCES decision_intake_trigger_v1(trigger_id),
    generation INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS decision_intake_source_trigger_v1(
    source_name TEXT NOT NULL,
    source_row_id TEXT NOT NULL,
    trigger_id TEXT NOT NULL REFERENCES decision_intake_trigger_v1(trigger_id),
    PRIMARY KEY(source_name,source_row_id,trigger_id)
);
CREATE TABLE IF NOT EXISTS decision_intake_risk_context_v1(
    context_id TEXT PRIMARY KEY,
    trigger_id TEXT NOT NULL UNIQUE REFERENCES decision_intake_trigger_v1(trigger_id),
    chain TEXT NOT NULL,
    network TEXT NOT NULL,
    token_address TEXT NOT NULL,
    available_at_utc TEXT NOT NULL,
    complete INTEGER NOT NULL CHECK(complete IN (0,1)),
    missing_fields_json TEXT NOT NULL,
    payload_json TEXT
);
CREATE TABLE IF NOT EXISTS decision_intake_snapshot_baseline_v1(
    component TEXT NOT NULL,
    chain TEXT NOT NULL,
    network TEXT NOT NULL,
    token_address TEXT NOT NULL,
    snapshot_id TEXT NOT NULL,
    snapshot_at_utc TEXT NOT NULL,
    metrics_json TEXT NOT NULL,
    PRIMARY KEY(component,chain,network,token_address)
);
CREATE TABLE IF NOT EXISTS decision_intake_telemetry_v1(
    cycle INTEGER PRIMARY KEY,
    recorded_at_utc TEXT NOT NULL,
    payload_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS decision_intake_warning_v1(
    warning_id TEXT PRIMARY KEY,
    cycle INTEGER NOT NULL,
    recorded_at_utc TEXT NOT NULL,
    code TEXT NOT NULL,
    context_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS dib_warning_code_cycle
    ON decision_intake_warning_v1(code,cycle);
CREATE TABLE IF NOT EXISTS decision_intake_counter_v1(
    name TEXT PRIMARY KEY,
    value INTEGER NOT NULL
);
"""

# Maintained aggregate counters.  They are derived data kept by SQLite triggers
# on decision_intake_{processed_source,trigger,risk_context}_v1, so every
# INSERT/UPDATE/DELETE (including INSERT OR IGNORE, which fires only for rows
# really inserted) updates them in the writer's own transaction.  They are
# rebuilt from the full-scan queries whenever the initialisation marker is
# missing or the row totals disagree.  Prefixed counters with value 0 are
# ignored on read, matching GROUP BY (which never lists empty groups).
_COUNTER_INIT_MARKER = "_initialised"
_COUNTER_PROCESSED = "processed_rows"
_COUNTER_TRIGGERS = "trigger_count"
_COUNTER_RISK_COMPLETE = "risk_contexts_complete"
_COUNTER_RISK_INCOMPLETE = "risk_contexts_incomplete"
_COUNTER_BY_SOURCE = "processed_by_source:"
_COUNTER_BY_TYPE = "triggers_by_type:"
_COUNTER_MISSING = "missing_field:"
_COUNTER_PREFIXES = (_COUNTER_BY_SOURCE, _COUNTER_BY_TYPE, _COUNTER_MISSING)


def _counter_trigger_sql() -> str:
    def simple(name: str, delta: int) -> str:
        return (
            f"INSERT INTO decision_intake_counter_v1(name,value) VALUES({name},{delta}) "
            "ON CONFLICT(name) DO UPDATE SET value=value+excluded.value;"
        )

    def missing(row: str, sign: int) -> str:
        return (
            "INSERT INTO decision_intake_counter_v1(name,value) "
            f"SELECT '{_COUNTER_MISSING}'||value,{sign}*COUNT(*) "
            f"FROM json_each({row}.missing_fields_json) WHERE true GROUP BY value "
            "ON CONFLICT(name) DO UPDATE SET value=value+excluded.value;"
        )

    def risk(row: str, sign: int) -> str:
        total = f"CASE WHEN {row}.complete=1 THEN '{_COUNTER_RISK_COMPLETE}' " \
                f"ELSE '{_COUNTER_RISK_INCOMPLETE}' END"
        return simple(total, sign) + missing(row, sign)

    def processed(row: str, sign: int) -> str:
        return (
            simple(f"'{_COUNTER_PROCESSED}'", sign)
            + simple(f"'{_COUNTER_BY_SOURCE}'||{row}.source_name", sign)
        )

    def trigger(row: str, sign: int) -> str:
        return (
            simple(f"'{_COUNTER_TRIGGERS}'", sign)
            + simple(f"'{_COUNTER_BY_TYPE}'||COALESCE(json_extract({row}.trigger_json,'$.trigger_kind'),'')", sign)
        )

    parts = []
    for table, label, fn, update_of in (
        ("decision_intake_processed_source_v1", "processed", processed, "source_name"),
        ("decision_intake_trigger_v1", "trigger", trigger, "trigger_json"),
        ("decision_intake_risk_context_v1", "risk", risk, "complete,missing_fields_json"),
    ):
        parts.append(
            f"CREATE TRIGGER IF NOT EXISTS dib_counter_{label}_ai AFTER INSERT ON {table} "
            f"BEGIN {fn('NEW', 1)} END;"
        )
        parts.append(
            f"CREATE TRIGGER IF NOT EXISTS dib_counter_{label}_ad AFTER DELETE ON {table} "
            f"BEGIN {fn('OLD', -1)} END;"
        )
        parts.append(
            f"CREATE TRIGGER IF NOT EXISTS dib_counter_{label}_au AFTER UPDATE OF {update_of} "
            f"ON {table} BEGIN {fn('OLD', -1)} {fn('NEW', 1)} END;"
        )
    return "\n".join(parts)


COUNTER_TRIGGERS_SQL = _counter_trigger_sql()


class DecisionIntakeBridgeStateErrorV1(RuntimeError):
    pass


class DecisionIntakeBridgeStateStoreV1:
    def __init__(
        self, path: str | Path, *, policy_digest: str, risk_seed_digest: str,
        admission_profile_digest: str | None = None,
        strict_evidence: bool = False,
    ) -> None:
        self.path = Path(path)
        self._strict_evidence = strict_evidence
        self.path.parent.mkdir(parents=True, exist_ok=True)
        # Consume the clean-close marker before the file is opened or written:
        # a crash after this point can never leave a marker that vouches for
        # a file this process modified.
        skip_integrity_check = consume_clean_close_marker_v1(
            self.path, db_schema_version=INTAKE_BRIDGE_SCHEMA_V1,
        )
        self.integrity_check_mode = INTEGRITY_CHECK_FULL
        self._connection = sqlite3.connect(self.path, timeout=30, isolation_level=None)
        self._connection.row_factory = sqlite3.Row
        self._connection.execute("PRAGMA journal_mode=WAL")
        self._connection.execute("PRAGMA synchronous=FULL")
        self._connection.execute("PRAGMA foreign_keys=ON")
        self._connection.executescript(SCHEMA_SQL)
        if strict_evidence:
            self._connection.executescript("""
                CREATE INDEX IF NOT EXISTS dib_trigger_source ON decision_intake_source_trigger_v1(trigger_id);
                CREATE TABLE IF NOT EXISTS dib_history_origin_v1(
                    record_id TEXT PRIMARY KEY, source_name TEXT NOT NULL, source_row_id TEXT NOT NULL
                ) WITHOUT ROWID;
                CREATE TABLE IF NOT EXISTS dib_history_capture_v1(
                    singleton INTEGER PRIMARY KEY CHECK(singleton=1), payload_json TEXT NOT NULL
                );
            """)
        row = self._connection.execute(
            "SELECT * FROM decision_intake_meta_v1 WHERE singleton=1"
        ).fetchone()
        admission = admission_meta_v1(self._connection)
        if row is not None and (None if admission is None else admission["profile_digest"]) != admission_profile_digest:
            self.close()
            raise DecisionIntakeBridgeStateErrorV1("ADMISSION_PROFILE_STATE_MISMATCH")
        if admission_profile_digest is not None:
            self._connection.executescript(ADMISSION_SCHEMA)
        if row is None:
            self._connection.execute("BEGIN IMMEDIATE")
            try:
                self._connection.execute(
                    """INSERT INTO decision_intake_meta_v1(
                           singleton,schema_version,policy_digest,risk_seed_digest,
                           generation,cycle,last_source
                       ) VALUES(1,?,?,?,1,0,NULL)""",
                    (INTAKE_BRIDGE_SCHEMA_V1, policy_digest, risk_seed_digest),
                )
                if admission_profile_digest is not None:
                    self._connection.execute(
                        "INSERT INTO decision_intake_admission_meta_v1 VALUES(1,?,0,?,NULL,NULL)",
                        (admission_profile_digest, INITIAL_DIGEST),
                    )
                self._connection.execute("COMMIT")
            except BaseException:
                if self._connection.in_transaction:
                    self._connection.execute("ROLLBACK")
                raise
        self._admission_enabled = admission_profile_digest is not None
        if row is not None and (
            row["schema_version"] != INTAKE_BRIDGE_SCHEMA_V1
            or row["policy_digest"] != policy_digest
            or row["risk_seed_digest"] != risk_seed_digest
        ):
            self.close()
            raise DecisionIntakeBridgeStateErrorV1(
                "bridge schema/policy/risk seed contradict existing state"
            )
        if row is not None:
            self._connection.execute(
                "UPDATE decision_intake_meta_v1 SET generation=generation+1 WHERE singleton=1"
            )
        if skip_integrity_check:
            self.integrity_check_mode = INTEGRITY_CHECK_SKIPPED_CLEAN_CLOSE
        elif self._connection.execute("PRAGMA integrity_check").fetchone()[0] != "ok":
            self.close()
            raise DecisionIntakeBridgeStateErrorV1("bridge state integrity check failed")
        self._ensure_counters()
        self._connection.executescript(COUNTER_TRIGGERS_SQL)

    # -- maintained counters -------------------------------------------------

    def _counter_totals_match(self) -> bool:
        stored = dict(self._connection.execute(
            "SELECT name,value FROM decision_intake_counter_v1 WHERE name IN (?,?,?,?,?)",
            (_COUNTER_INIT_MARKER, _COUNTER_PROCESSED, _COUNTER_TRIGGERS,
             _COUNTER_RISK_COMPLETE, _COUNTER_RISK_INCOMPLETE),
        ))
        if _COUNTER_INIT_MARKER not in stored:
            return False
        actual = self._connection.execute(
            """SELECT (SELECT COUNT(*) FROM decision_intake_processed_source_v1),
                      (SELECT COUNT(*) FROM decision_intake_trigger_v1),
                      (SELECT COUNT(*) FROM decision_intake_risk_context_v1 WHERE complete=1),
                      (SELECT COUNT(*) FROM decision_intake_risk_context_v1 WHERE complete=0)"""
        ).fetchone()
        return (
            stored.get(_COUNTER_PROCESSED), stored.get(_COUNTER_TRIGGERS),
            stored.get(_COUNTER_RISK_COMPLETE), stored.get(_COUNTER_RISK_INCOMPLETE),
        ) == tuple(int(value) for value in actual)

    def _ensure_counters(self) -> None:
        """Build the counters once; rebuild only if the row totals contradict them."""
        if self._counter_totals_match():
            return
        self._connection.execute("BEGIN IMMEDIATE")
        try:
            if not self._counter_totals_match():
                self._rebuild_counters()
            self._connection.execute("COMMIT")
        except BaseException:
            if self._connection.in_transaction:
                self._connection.execute("ROLLBACK")
            raise

    def _rebuild_counters(self) -> None:
        full = self._scan_stats()
        self._connection.execute("DELETE FROM decision_intake_counter_v1")
        rows: list[tuple[str, int]] = [
            (_COUNTER_PROCESSED, full["processed_rows"]),
            (_COUNTER_TRIGGERS, full["trigger_count"]),
            (_COUNTER_RISK_COMPLETE, full["risk_contexts_complete"]),
            (_COUNTER_RISK_INCOMPLETE, full["risk_contexts_incomplete"]),
            (_COUNTER_INIT_MARKER, 1),
        ]
        rows += [(_COUNTER_BY_SOURCE + k, v) for k, v in full["processed_by_source"].items()]
        rows += [(_COUNTER_BY_TYPE + k, v) for k, v in full["triggers_by_type"].items()]
        rows += [
            (_COUNTER_MISSING + k, v)
            for k, v in self._scan_missing_field_frequency().items()
        ]
        self._connection.executemany(
            "INSERT INTO decision_intake_counter_v1(name,value) VALUES(?,?)", rows,
        )

    def _prefixed_counters(self, prefix: str) -> dict[str, int]:
        # ';' is the character after ':', so this is an exact prefix range scan.
        return {
            row[0][len(prefix):]: int(row[1]) for row in self._connection.execute(
                """SELECT name,value FROM decision_intake_counter_v1
                   WHERE name>=? AND name<? AND value<>0 ORDER BY name""",
                (prefix, prefix[:-1] + chr(ord(prefix[-1]) + 1)),
            )
        }

    def processed_row_ids(self, source_name: str) -> frozenset[str]:
        return frozenset(row[0] for row in self._connection.execute(
            """SELECT source_row_id FROM decision_intake_processed_source_v1
               WHERE source_name=?""",
            (source_name,),
        ))

    def is_processed(self, source_name: str, source_row_id: str) -> bool:
        return self._connection.execute(
            """SELECT 1 FROM decision_intake_processed_source_v1
               WHERE source_name=? AND source_row_id=?""",
            (source_name, source_row_id),
        ).fetchone() is not None

    def processed_at(self, source_name: str, source_row_id: str) -> str | None:
        row = self._connection.execute(
            """SELECT available_at_utc FROM decision_intake_processed_source_v1
               WHERE source_name=? AND source_row_id=?""", (source_name, source_row_id),
        ).fetchone()
        return None if row is None else row[0]

    def watermark(self, source_name: str) -> dict[str, Any]:
        row = self._connection.execute(
            "SELECT * FROM decision_intake_watermark_v1 WHERE source_name=?",
            (source_name,),
        ).fetchone()
        return {
            "source_name": source_name,
            "last_event_at_utc": None if row is None else row["last_event_at_utc"],
            "last_row_id": None if row is None else row["last_row_id"],
            "bootstrap_complete": False if row is None else bool(row["bootstrap_complete"]),
        }

    def mark_bootstrap_complete(self, source_name: str) -> None:
        self._connection.execute(
            """INSERT INTO decision_intake_watermark_v1(
                   source_name,last_event_at_utc,last_row_id,bootstrap_complete
               ) VALUES(?,NULL,NULL,1)
               ON CONFLICT(source_name) DO UPDATE SET bootstrap_complete=1""",
            (source_name,),
        )

    @staticmethod
    def _trigger_json(trigger: ShadowDecisionTriggerV1) -> str:
        return json.dumps(
            trigger.to_dict(), sort_keys=True, separators=(",", ":"),
            ensure_ascii=True, allow_nan=False,
        )

    def record_source(
        self, *, source_name: str, source_row_id: str, source_digest: str,
        source_event_at_utc: str, available_at_utc: str,
        metadata: dict[str, Any], triggers: Iterable[ShadowDecisionTriggerV1],
        risk_records: Iterable[dict[str, Any]],
        snapshot_baselines: Iterable[dict[str, Any]] = (),
        admission: dict[str, Any] | None = None,
        admission_reservation: dict[str, Any] | None = None,
    ) -> tuple[int, int]:
        event_at = canonical_utc(source_event_at_utc)
        available = canonical_utc(available_at_utc)
        metadata_json = json.dumps(
            metadata, sort_keys=True, separators=(",", ":"), allow_nan=False,
        )
        trigger_rows = tuple(triggers)
        risks = tuple(risk_records)
        baselines = tuple(snapshot_baselines)
        if self._admission_enabled != (admission is not None):
            raise DecisionIntakeBridgeStateErrorV1("ADMISSION_VERDICT_REQUIRED")
        self._connection.execute("BEGIN IMMEDIATE")
        try:
            prior = self._connection.execute(
                """SELECT source_digest,source_event_at_utc,available_at_utc,metadata_json
                   FROM decision_intake_processed_source_v1
                   WHERE source_name=? AND source_row_id=?""",
                (source_name, source_row_id),
            ).fetchone()
            expected = (source_digest, event_at, available, metadata_json)
            if prior is not None:
                if tuple(prior) != expected:
                    raise DecisionIntakeBridgeStateErrorV1(
                        "processed source identity payload contradiction"
                    )
                self._connection.execute("COMMIT")
                return 0, 0
            inserted = 0
            if self._strict_evidence:
                self._connection.executemany(
                    "INSERT OR IGNORE INTO dib_history_origin_v1 VALUES(?,?,?)",
                    ((record_id, source_name, source_row_id) for record_id in metadata["history_record_ids"]),
                )
            for trigger in trigger_rows:
                payload = self._trigger_json(trigger)
                existing = self._connection.execute(
                    "SELECT trigger_json FROM decision_intake_trigger_v1 WHERE trigger_id=?",
                    (trigger.trigger_id,),
                ).fetchone()
                if existing is not None and existing[0] != payload:
                    raise DecisionIntakeBridgeStateErrorV1(
                        "trigger identity payload contradiction"
                    )
                if existing is None:
                    self._connection.execute(
                        """INSERT INTO decision_intake_trigger_v1(
                               trigger_id,evaluated_at_utc,durable_order,trigger_json
                           ) VALUES(?,?,?,?)""",
                        (trigger.trigger_id, trigger.evaluated_at_utc,
                         trigger.durable_order, payload),
                    )
                    inserted += 1
                self._connection.execute(
                    """INSERT OR IGNORE INTO decision_intake_source_trigger_v1(
                           source_name,source_row_id,trigger_id) VALUES(?,?,?)""",
                    (source_name, source_row_id, trigger.trigger_id),
                )
            risk_inserted = 0
            for risk in risks:
                encoded = None if risk.get("payload") is None else json.dumps(
                    risk["payload"], sort_keys=True, separators=(",", ":"),
                    allow_nan=False,
                )
                missing = json.dumps(
                    sorted(risk.get("missing_fields", ())), separators=(",", ":"),
                )
                existing = self._connection.execute(
                    """SELECT context_id,chain,network,token_address,available_at_utc,
                              complete,missing_fields_json,payload_json
                       FROM decision_intake_risk_context_v1 WHERE trigger_id=?""",
                    (risk["trigger_id"],),
                ).fetchone()
                values = (
                    risk["context_id"], risk["chain"], risk["network"],
                    risk["token_address"], canonical_utc(risk["available_at_utc"]),
                    int(bool(risk["complete"])), missing, encoded,
                )
                if existing is not None and tuple(existing) != values:
                    raise DecisionIntakeBridgeStateErrorV1(
                        "risk context identity payload contradiction"
                    )
                if existing is None:
                    self._connection.execute(
                        """INSERT INTO decision_intake_risk_context_v1(
                               context_id,trigger_id,chain,network,token_address,
                               available_at_utc,complete,missing_fields_json,payload_json
                           ) VALUES(?,?,?,?,?,?,?,?,?)""",
                        (risk["context_id"], risk["trigger_id"], *values[1:]),
                    )
                    risk_inserted += 1
            for baseline in baselines:
                self._connection.execute(
                    """INSERT INTO decision_intake_snapshot_baseline_v1(
                           component,chain,network,token_address,snapshot_id,
                           snapshot_at_utc,metrics_json
                       ) VALUES(?,?,?,?,?,?,?)
                       ON CONFLICT(component,chain,network,token_address) DO UPDATE SET
                           snapshot_id=excluded.snapshot_id,
                           snapshot_at_utc=excluded.snapshot_at_utc,
                           metrics_json=excluded.metrics_json""",
                    (
                        baseline["component"], baseline["chain"],
                        baseline["network"], baseline["token_address"],
                        baseline["snapshot_id"],
                        canonical_utc(baseline["snapshot_at_utc"]),
                        json.dumps(
                            baseline["metrics"], sort_keys=True,
                            separators=(",", ":"), allow_nan=False,
                        ),
                    ),
                )
            self._connection.execute(
                """INSERT INTO decision_intake_processed_source_v1(
                       source_name,source_row_id,source_digest,source_event_at_utc,
                       available_at_utc,metadata_json
                   ) VALUES(?,?,?,?,?,?)""",
                (source_name, source_row_id, source_digest, event_at, available,
                 metadata_json),
            )
            if admission is not None:
                if admission_reservation is not None:
                    self.reserve_admission_source(admission_reservation)
                record_admission_v1(self._connection, admission)
            elif self._strict_evidence and metadata["history_record_ids"]:
                capture = self.history_capture()
                if capture is None or (
                    capture["source_name"], capture["source_row_id"],
                    capture["source_digest"], capture["available_at_utc"],
                ) != (source_name, source_row_id, source_digest, available):
                    raise DecisionIntakeBridgeStateErrorV1("EVIDENCE_HISTORY_CAPTURE_MISMATCH")
                self._connection.execute("DELETE FROM dib_history_capture_v1 WHERE singleton=1")
            watermark = self.watermark(source_name)
            old_key = (
                watermark["last_event_at_utc"] or "", watermark["last_row_id"] or "",
            )
            new_key = (event_at, source_row_id)
            last_event, last_row = max(old_key, new_key)
            self._connection.execute(
                """INSERT INTO decision_intake_watermark_v1(
                       source_name,last_event_at_utc,last_row_id,bootstrap_complete
                   ) VALUES(?,?,?,0)
                   ON CONFLICT(source_name) DO UPDATE SET
                       last_event_at_utc=excluded.last_event_at_utc,
                       last_row_id=excluded.last_row_id""",
                (source_name, last_event, last_row),
            )
            self._connection.execute(
                "UPDATE decision_intake_meta_v1 SET last_source=? WHERE singleton=1",
                (source_name,),
            )
            self._connection.execute("COMMIT")
            return inserted, risk_inserted
        except BaseException:
            if self._connection.in_transaction:
                self._connection.execute("ROLLBACK")
            raise

    def enable_close_proof_indexes(self):
        """Maintain the exact coverage and publication predicates from campaign start."""
        self._connection.execute("""
            CREATE INDEX IF NOT EXISTS dib_coverage_origins
            ON decision_intake_admission_v1(sequence,token_address,available_at_utc)
            WHERE json_extract(payload_json,'$.source_name')='FUSED_SNAPSHOTS'
              AND json_extract(payload_json,'$.verdict.state')='ADMITTED'
        """)
        self._connection.execute("""
            CREATE INDEX IF NOT EXISTS dib_published_mint
            ON decision_intake_trigger_v1(json_extract(trigger_json,'$.identity.token_address'))
        """)

    def latest_snapshot_admission(self, token, event_at, row_id, available_at, *, source_highwater=None):
        sequence = self._connection.execute(
            "SELECT sequence FROM decision_intake_admission_meta_v1 WHERE singleton=1",
        ).fetchone()[0]
        return latest_snapshot_admission_v1(
            self._connection, token, event_at, row_id, available_at, before_sequence=sequence + 1,
            source_highwater=source_highwater,
        )

    def snapshot_admission_parent(self, row_id, *, source_highwater):
        return snapshot_admission_parent_v1(self._connection, row_id, source_highwater=source_highwater)

    def record_admission_coverage(self, coverage):
        self._connection.execute(
            "UPDATE decision_intake_admission_meta_v1 SET coverage_json=? WHERE singleton=1",
            (json.dumps(coverage, sort_keys=True),),
        )

    def admission_inflight(self):
        stored = self._connection.execute(
            "SELECT inflight_json FROM decision_intake_admission_meta_v1 WHERE singleton=1",
        ).fetchone()[0]
        return None if stored is None else json.loads(stored)

    def history_capture(self):
        stored = self._connection.execute(
            "SELECT payload_json FROM dib_history_capture_v1 WHERE singleton=1",
        ).fetchone()
        return None if stored is None else json.loads(stored[0])

    def reserve_history_capture(self, source):
        self._connection.execute(
            "INSERT INTO dib_history_capture_v1 VALUES(1,?)", (json.dumps(source, sort_keys=True),),
        )

    def pending_source_reads(self, source):
        if self._connection.execute(
            "SELECT 1 FROM sqlite_master WHERE name='decision_intake_source_read_v1'",
        ).fetchone() is None:
            return {}
        return {
            row["source_row_id"]: row for row in self._connection.execute(
                """SELECT r.* FROM decision_intake_source_read_v1 r
                   LEFT JOIN decision_intake_processed_source_v1 p USING(source_name,source_row_id)
                   WHERE r.source_name=? AND p.source_row_id IS NULL""", (source,),
            )
        }

    def record_source_reads(self, source, rows, source_highwater, read_at, observation_highwater):
        self._connection.execute("BEGIN IMMEDIATE")
        try:
            self._connection.execute(SOURCE_READ_SCHEMA)
            self._connection.executemany(
                "INSERT INTO decision_intake_source_read_v1 VALUES(?,?,?,?,?,?)",
                ((source, row_id, rowid, source_highwater, read_at, observation_highwater)
                 for row_id, rowid in rows),
            )
            self._connection.commit()
        except BaseException:
            self._connection.rollback()
            raise

    def reserve_admission_source(self, source):
        cursor = self._connection.execute(
            """UPDATE decision_intake_admission_meta_v1 SET inflight_json=?
               WHERE singleton=1 AND inflight_json IS NULL""",
            (json.dumps(source, sort_keys=True),),
        )
        if cursor.rowcount != 1:
            raise DecisionIntakeBridgeStateErrorV1("ADMISSION_SOURCE_ALREADY_INFLIGHT")

    def snapshot_baseline(
        self, component: str, chain: str, network: str, token_address: str,
    ) -> dict[str, Any] | None:
        row = self._connection.execute(
            """SELECT snapshot_id,snapshot_at_utc,metrics_json
               FROM decision_intake_snapshot_baseline_v1
               WHERE component=? AND chain=? AND network=? AND token_address=?""",
            (component, chain, network, token_address),
        ).fetchone()
        return None if row is None else {
            "snapshot_id": row[0], "snapshot_at_utc": row[1],
            "metrics": json.loads(row[2]),
        }

    def set_snapshot_baseline(
        self, *, component: str, chain: str, network: str, token_address: str,
        snapshot_id: str, snapshot_at_utc: str, metrics: dict[str, Any],
    ) -> None:
        self._connection.execute(
            """INSERT INTO decision_intake_snapshot_baseline_v1(
                   component,chain,network,token_address,snapshot_id,
                   snapshot_at_utc,metrics_json
               ) VALUES(?,?,?,?,?,?,?)
               ON CONFLICT(component,chain,network,token_address) DO UPDATE SET
                   snapshot_id=excluded.snapshot_id,
                   snapshot_at_utc=excluded.snapshot_at_utc,
                   metrics_json=excluded.metrics_json""",
            (component, chain, network, token_address, snapshot_id,
             canonical_utc(snapshot_at_utc), json.dumps(
                 metrics, sort_keys=True, separators=(",", ":"), allow_nan=False,
             )),
        )

    def ordered_triggers(self) -> tuple[ShadowDecisionTriggerV1, ...]:
        return tuple(ShadowDecisionTriggerV1.from_dict(json.loads(row[0])) for row in (
            self._connection.execute(
                """SELECT trigger_json FROM decision_intake_trigger_v1
                   ORDER BY evaluated_at_utc,durable_order,trigger_id"""
            )
        ))

    def iter_trigger_json(self) -> Iterable[str]:
        """Stored canonical trigger JSON, in ``ordered_triggers`` order.

        ``_trigger_json`` stores ``to_dict()`` with sorted keys and compact
        separators, which is exactly the line ``triggers.jsonl`` publishes, so
        the export can stream these strings without re-validating each row.
        """
        for row in self._connection.execute(
            """SELECT trigger_json FROM decision_intake_trigger_v1
               ORDER BY evaluated_at_utc,durable_order,trigger_id"""
        ):
            yield row[0]

    def publication_frontier(self) -> dict[str, Any] | None:
        row = self._connection.execute(
            "SELECT * FROM decision_intake_publication_frontier_v1 WHERE singleton=1"
        ).fetchone()
        if row is None:
            return None
        return {
            **dict(row),
            "trigger_ids": tuple(item[0] for item in self._connection.execute(
                """SELECT trigger_id
                   FROM decision_intake_publication_closed_trigger_v1
                   ORDER BY trigger_id"""
            )),
        }

    def publication_frontier_meta(self) -> dict[str, Any] | None:
        """Singleton frontier row only: ``publication_frontier()`` minus ``trigger_ids``.

        Constant cost; use it where the closed trigger identities are not needed.
        """
        row = self._connection.execute(
            "SELECT * FROM decision_intake_publication_frontier_v1 WHERE singleton=1"
        ).fetchone()
        return None if row is None else dict(row)

    def close_publication_frontier(
        self, *, closed_through_utc: str, producer_closed_at_utc: str,
        closed_prefix: bool = False,
        should_yield: Callable[[], bool] | None = None,
        admission_coverage: dict[str, int] | None = None,
        freeze_admission_capture: bool = False,
    ) -> dict[str, Any] | None:
        """Atomically persist the exact cumulative closed publication prefix.

        ``closed_prefix=False`` closes every durable trigger (the final freeze
        and legacy callers).  ``closed_prefix=True`` closes only the triggers
        with ``evaluated_at_utc <= closed_through_utc`` (B8, 2026-11-14).
        """
        self._connection.execute("BEGIN IMMEDIATE")
        try:
            frontier = self._close_publication_frontier(
                closed_through_utc=closed_through_utc,
                producer_closed_at_utc=producer_closed_at_utc,
                closed_prefix=closed_prefix,
                should_yield=should_yield,
            )
            if frontier is None:
                self._connection.rollback()
            else:
                if admission_coverage is not None:
                    self.record_admission_coverage(admission_coverage)
                if freeze_admission_capture:
                    # Preserve the reservation for close proof without recording an admission.
                    self._connection.execute("""INSERT INTO dib_history_capture_v1
                        SELECT singleton,inflight_json FROM decision_intake_admission_meta_v1
                        WHERE singleton=1 AND inflight_json IS NOT NULL""")
                    self._connection.execute("""UPDATE decision_intake_admission_meta_v1
                        SET inflight_json=NULL WHERE singleton=1 AND inflight_json IS NOT NULL""")
                self._connection.execute("COMMIT")
            return frontier
        except Exception:
            if self._connection.in_transaction:
                self._connection.execute("ROLLBACK")
            raise

    def _close_publication_frontier(
        self, *, closed_through_utc: str, producer_closed_at_utc: str,
        closed_prefix: bool = False,
        should_yield: Callable[[], bool] | None = None,
    ) -> dict[str, Any] | None:
        """Persist the exact cumulative closed set.

        The closed set is the whole durable trigger table, or with
        ``closed_prefix`` its chronological prefix ``evaluated_at_utc <=
        closed_through_utc`` (a cut on ``evaluated_at_utc`` never separates
        triggers that share it, so the set is contiguous in the chronology
        key).  ``durable_trigger_count`` is the number of CLOSED members.
        """
        closed_through = canonical_utc(closed_through_utc)
        producer_closed = canonical_utc(producer_closed_at_utc)
        if should_yield is None:
            triggers = self.ordered_triggers()
        else:
            loaded = []
            for index, payload in enumerate(self.iter_trigger_json()):
                if index % 128 == 0 and should_yield():
                    return None
                loaded.append(ShadowDecisionTriggerV1.from_dict(json.loads(payload)))
            triggers = tuple(loaded)
        if closed_prefix:
            if closed_through > producer_closed:
                raise DecisionIntakeBridgeStateErrorV1(
                    "publication frontier cut is beyond the producer closure"
                )
            triggers = tuple(
                trigger for trigger in triggers
                if trigger.evaluated_at_utc <= closed_through
            )
        identities = tuple(sorted(trigger.trigger_id for trigger in triggers))
        digest = canonical_digest({"identities": identities})
        ordered = sorted(triggers, key=lambda trigger: (
            trigger.evaluated_at_utc, trigger.durable_order,
            trigger.trigger_kind.value, trigger.trigger_id,
        ))
        maximum = None if not ordered else (
            ordered[-1].evaluated_at_utc, ordered[-1].durable_order,
            ordered[-1].trigger_kind.value, ordered[-1].trigger_id,
        )
        existing = self._connection.execute(
            "SELECT * FROM decision_intake_publication_frontier_v1 WHERE singleton=1"
        ).fetchone()
        prior_ids = {
            row[0] for row in self._connection.execute(
                "SELECT trigger_id FROM decision_intake_publication_closed_trigger_v1"
            )
        }
        new_ids = set(identities)
        if existing is not None and (
            closed_through < existing["closed_through_utc"]
            or producer_closed < existing["producer_closed_at_utc"]
        ):
            # closed_through_utc never regresses (B8).  The cut planner cannot
            # produce a smaller value unless a caller repeats a boundary.
            raise DecisionIntakeBridgeStateErrorV1(
                "publication frontier closure timestamp regressed"
            )
        if not prior_ids.issubset(new_ids):
            raise DecisionIntakeBridgeStateErrorV1(
                "publication frontier removed a durable trigger"
            )
        if existing is not None:
            additions_floor = existing["closed_through_utc"]
            old_max = None if existing["max_trigger_id"] is None else (
                existing["max_evaluated_at_utc"], int(existing["max_durable_order"]),
                existing["max_trigger_kind"], existing["max_trigger_id"],
            )
            old_count = int(existing["durable_trigger_count"])
            if len(triggers) < old_count:
                raise DecisionIntakeBridgeStateErrorV1(
                    "publication frontier trigger count regressed"
                )
            additions = [
                trigger for trigger in ordered
                if trigger.trigger_id not in prior_ids
            ]
            if any(trigger.evaluated_at_utc < additions_floor for trigger in additions):
                # A trigger created after a close may never be stamped below the
                # closed_through_utc that close promised (B8 late-row guarantee).
                # Equality is left to the maximum-key check below: it can only
                # arise when a caller repeats a boundary, and such an addition
                # still sorts after every closed member.
                raise DecisionIntakeBridgeStateErrorV1(
                    "publication frontier chronology regressed"
                )
            if old_max is not None and len(triggers) > old_count:
                if any((
                    trigger.evaluated_at_utc, trigger.durable_order,
                    trigger.trigger_kind.value, trigger.trigger_id,
                ) <= old_max for trigger in additions):
                    raise DecisionIntakeBridgeStateErrorV1(
                        "publication frontier chronology regressed"
                    )
            generation = int(existing["generation"]) + (
                1 if len(triggers) > old_count else 0
            )
        else:
            generation = 1
        for trigger_id in sorted(new_ids - prior_ids):
            if should_yield is not None and should_yield():
                return None
            self._connection.execute(
                """INSERT INTO decision_intake_publication_closed_trigger_v1(
                       trigger_id,generation) VALUES(?,?)""",
                (trigger_id, generation),
            )
        if should_yield is not None and should_yield():
            return None
        self._connection.execute(
            """INSERT INTO decision_intake_publication_frontier_v1(
                   singleton,generation,durable_trigger_count,max_evaluated_at_utc,
                   max_durable_order,max_trigger_kind,max_trigger_id,identity_digest,
                   closed_through_utc,producer_closed_at_utc
               ) VALUES(1,?,?,?,?,?,?,?,?,?)
               ON CONFLICT(singleton) DO UPDATE SET
                   generation=excluded.generation,
                   durable_trigger_count=excluded.durable_trigger_count,
                   max_evaluated_at_utc=excluded.max_evaluated_at_utc,
                   max_durable_order=excluded.max_durable_order,
                   max_trigger_kind=excluded.max_trigger_kind,
                   max_trigger_id=excluded.max_trigger_id,
                   identity_digest=excluded.identity_digest,
                   closed_through_utc=excluded.closed_through_utc,
                   producer_closed_at_utc=excluded.producer_closed_at_utc""",
            (
                generation, len(triggers),
                None if maximum is None else maximum[0],
                None if maximum is None else maximum[1],
                None if maximum is None else maximum[2],
                None if maximum is None else maximum[3], digest,
                closed_through, producer_closed,
            ),
        )
        return self.publication_frontier()

    def iter_risk_records(
        self, *, complete: bool | None = None,
    ) -> Iterable[dict[str, Any]]:
        """Risk records one at a time, in ``risk_records`` order.

        ``complete`` filters to complete (True) or incomplete (False) rows;
        relative order is the global (available_at_utc, context_id) order.
        """
        sql = """SELECT context_id,trigger_id,chain,network,token_address,
                        available_at_utc,complete,missing_fields_json,payload_json
                 FROM decision_intake_risk_context_v1"""
        if complete is not None:
            sql += " WHERE complete=1" if complete else " WHERE complete=0"
        sql += " ORDER BY available_at_utc,context_id"
        for row in self._connection.execute(sql):
            yield {
                "context_id": row[0], "trigger_id": row[1], "chain": row[2],
                "network": row[3], "token_address": row[4],
                "available_at_utc": row[5], "complete": bool(row[6]),
                "missing_fields": json.loads(row[7]),
                "payload": None if row[8] is None else json.loads(row[8]),
            }

    def risk_records(self, *, complete_only: bool = True) -> tuple[dict[str, Any], ...]:
        return tuple(self.iter_risk_records(complete=True if complete_only else None))

    def export_counts(self) -> tuple[int, int, int]:
        """(triggers, complete risk records, incomplete risk records)."""
        row = self._connection.execute(
            """SELECT (SELECT COUNT(*) FROM decision_intake_trigger_v1),
                      (SELECT COUNT(*) FROM decision_intake_risk_context_v1 WHERE complete=1),
                      (SELECT COUNT(*) FROM decision_intake_risk_context_v1 WHERE complete=0)"""
        ).fetchone()
        return int(row[0]), int(row[1]), int(row[2])

    def missing_field_frequency(self) -> dict[str, int]:
        """Per-field count of missing risk fields, sorted by field name."""
        return self._prefixed_counters(_COUNTER_MISSING)

    def _scan_missing_field_frequency(self) -> dict[str, int]:
        """Full-scan reference for ``missing_field_frequency`` (init and tests)."""
        return {
            row[0]: int(row[1]) for row in self._connection.execute(
                """SELECT value,COUNT(*)
                   FROM decision_intake_risk_context_v1,
                        json_each(decision_intake_risk_context_v1.missing_fields_json)
                   GROUP BY value ORDER BY value"""
            )
        }

    def report_aggregates(self) -> dict[str, Any]:
        """Trigger set summary used by the bridge report, computed in SQL."""
        first = self._connection.execute(
            """SELECT evaluated_at_utc FROM decision_intake_trigger_v1
               ORDER BY evaluated_at_utc,durable_order,trigger_id LIMIT 1"""
        ).fetchone()
        last = self._connection.execute(
            """SELECT evaluated_at_utc FROM decision_intake_trigger_v1
               ORDER BY evaluated_at_utc DESC,durable_order DESC,trigger_id DESC
               LIMIT 1"""
        ).fetchone()
        return {
            "tokens": sorted(row[0] for row in self._connection.execute(
                """SELECT DISTINCT json_extract(trigger_json,'$.identity.token_address')
                   FROM decision_intake_trigger_v1"""
            )),
            "source_types": sorted(row[0] for row in self._connection.execute(
                """SELECT DISTINCT json_extract(trigger_json,'$.trigger_kind')
                   FROM decision_intake_trigger_v1"""
            )),
            "first": None if first is None else first[0],
            "last": None if last is None else last[0],
            "expected_defer_reasons": sorted(row[0] for row in self._connection.execute(
                """SELECT DISTINCT value
                   FROM decision_intake_risk_context_v1,
                        json_each(decision_intake_risk_context_v1.missing_fields_json)"""
            )),
        }

    def recent_telemetry_backlogs(self, count: int) -> list[int]:
        """``backlog`` of the last ``count`` telemetry rows, oldest first."""
        if count < 1:
            return []
        rows = self._connection.execute(
            """SELECT json_extract(payload_json,'$.backlog')
               FROM decision_intake_telemetry_v1 ORDER BY cycle DESC LIMIT ?""",
            (count,),
        ).fetchall()
        return [int(row[0] or 0) for row in reversed(rows)]

    def next_cycle(self) -> int:
        self._connection.execute(
            "UPDATE decision_intake_meta_v1 SET cycle=cycle+1 WHERE singleton=1"
        )
        return int(self._connection.execute(
            "SELECT cycle FROM decision_intake_meta_v1 WHERE singleton=1"
        ).fetchone()[0])

    def current_cycle(self) -> int:
        return int(self._connection.execute(
            "SELECT cycle FROM decision_intake_meta_v1 WHERE singleton=1"
        ).fetchone()[0])

    def last_source(self) -> str | None:
        return self._connection.execute(
            "SELECT last_source FROM decision_intake_meta_v1 WHERE singleton=1"
        ).fetchone()[0]

    def set_last_source(self, source_name: str) -> None:
        self._connection.execute(
            "UPDATE decision_intake_meta_v1 SET last_source=? WHERE singleton=1",
            (source_name,),
        )

    def watermarks(self) -> tuple[dict[str, Any], ...]:
        return tuple(dict(row) for row in self._connection.execute(
            """SELECT source_name,last_event_at_utc,last_row_id,bootstrap_complete
               FROM decision_intake_watermark_v1 ORDER BY source_name"""
        ))

    def stats(self) -> dict[str, Any]:
        """Aggregate counts from the maintained counters (no table scans)."""
        totals = dict(self._connection.execute(
            "SELECT name,value FROM decision_intake_counter_v1 WHERE name IN (?,?,?,?)",
            (_COUNTER_PROCESSED, _COUNTER_TRIGGERS, _COUNTER_RISK_COMPLETE,
             _COUNTER_RISK_INCOMPLETE),
        ))
        return {
            "processed_rows": int(totals.get(_COUNTER_PROCESSED, 0)),
            "trigger_count": int(totals.get(_COUNTER_TRIGGERS, 0)),
            "risk_contexts_complete": int(totals.get(_COUNTER_RISK_COMPLETE, 0)),
            "risk_contexts_incomplete": int(totals.get(_COUNTER_RISK_INCOMPLETE, 0)),
            "processed_by_source": self._prefixed_counters(_COUNTER_BY_SOURCE),
            "triggers_by_type": self._prefixed_counters(_COUNTER_BY_TYPE),
            "watermarks": self.watermarks(),
        }

    def _scan_stats(self) -> dict[str, Any]:
        """Full-scan reference for ``stats`` (init and tests)."""
        return {
            "processed_rows": int(self._connection.execute(
                "SELECT COUNT(*) FROM decision_intake_processed_source_v1"
            ).fetchone()[0]),
            "trigger_count": int(self._connection.execute(
                "SELECT COUNT(*) FROM decision_intake_trigger_v1"
            ).fetchone()[0]),
            "risk_contexts_complete": int(self._connection.execute(
                "SELECT COUNT(*) FROM decision_intake_risk_context_v1 WHERE complete=1"
            ).fetchone()[0]),
            "risk_contexts_incomplete": int(self._connection.execute(
                "SELECT COUNT(*) FROM decision_intake_risk_context_v1 WHERE complete=0"
            ).fetchone()[0]),
            "processed_by_source": {
                row[0]: int(row[1]) for row in self._connection.execute(
                    """SELECT source_name,COUNT(*)
                       FROM decision_intake_processed_source_v1
                       GROUP BY source_name ORDER BY source_name"""
                )
            },
            "triggers_by_type": {
                row[0]: int(row[1]) for row in self._connection.execute(
                    """SELECT json_extract(trigger_json,'$.trigger_kind'),COUNT(*)
                       FROM decision_intake_trigger_v1
                       GROUP BY json_extract(trigger_json,'$.trigger_kind')
                       ORDER BY json_extract(trigger_json,'$.trigger_kind')"""
                )
            },
            "watermarks": self.watermarks(),
        }

    def append_telemetry(self, cycle: int, recorded_at_utc: str, payload: dict) -> None:
        encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False)
        self._connection.execute(
            """INSERT INTO decision_intake_telemetry_v1(
                   cycle,recorded_at_utc,payload_json) VALUES(?,?,?)""",
            (cycle, canonical_utc(recorded_at_utc), encoded),
        )

    def append_warning(
        self, *, warning_id: str, cycle: int, recorded_at_utc: str,
        code: DecisionIntakeWarningCodeV1, context: dict[str, Any],
    ) -> bool:
        result = self._connection.execute(
            """INSERT OR IGNORE INTO decision_intake_warning_v1(
                   warning_id,cycle,recorded_at_utc,code,context_json
               ) VALUES(?,?,?,?,?)""",
            (warning_id, cycle, canonical_utc(recorded_at_utc), code.value,
             json.dumps(context, sort_keys=True, separators=(",", ":"), allow_nan=False)),
        )
        return result.rowcount > 0

    def latest_warning_cycle(self, code: DecisionIntakeWarningCodeV1) -> int | None:
        row = self._connection.execute(
            "SELECT MAX(cycle) FROM decision_intake_warning_v1 WHERE code=?",
            (code.value,),
        ).fetchone()
        return None if row[0] is None else int(row[0])

    def telemetry(self) -> tuple[dict, ...]:
        return tuple(json.loads(row[0]) for row in self._connection.execute(
            "SELECT payload_json FROM decision_intake_telemetry_v1 ORDER BY cycle"
        ))

    def warnings(self) -> tuple[dict[str, Any], ...]:
        return tuple({
            "warning_id": row[0], "cycle": int(row[1]),
            "recorded_at_utc": row[2], "code": row[3],
            "context": json.loads(row[4]),
        } for row in self._connection.execute(
            """SELECT warning_id,cycle,recorded_at_utc,code,context_json
               FROM decision_intake_warning_v1 ORDER BY cycle,warning_id"""
        ))

    def close(self) -> None:
        self._connection.close()

    def close_clean(self) -> None:
        """Close after a TRUNCATE checkpoint and record the clean-close marker.

        Only for a normal shutdown (no exception in flight).  If the
        checkpoint is busy or WAL content remains, no marker is written and
        the next open runs the full integrity check.
        """
        checkpointed = checkpoint_truncate_ok(self._connection)
        self._connection.close()
        if checkpointed:
            write_clean_close_marker_v1(
                self.path, db_schema_version=INTAKE_BRIDGE_SCHEMA_V1,
            )

    def __enter__(self):
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


__all__ = ["DecisionIntakeBridgeStateErrorV1", "DecisionIntakeBridgeStateStoreV1"]
