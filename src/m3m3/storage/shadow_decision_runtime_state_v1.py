"""Durable queue and stage checkpoints for the V6.8.1 decision runtime."""
from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import heapq
import json
from pathlib import Path
import sqlite3
from typing import Any, Callable, Mapping

from m3m3.decision.decision_contract_v1 import DecisionV1
from m3m3.decision.shadow_decision_runtime_contract_v1 import (
    SHADOW_DECISION_RUNTIME_SCHEMA_V1, ShadowDecisionAdmissionStateV1,
    ShadowDecisionFailureCodeV1, ShadowDecisionHealthWarningCodeV1,
    ShadowDecisionPipelineStateV1, ShadowDecisionRuntimeCrashV1,
    ShadowDecisionRuntimeItemV1,
    ShadowDecisionRuntimePolicyV1, ShadowDecisionTriggerV1,
    load_rejection_receipt_v1, shadow_decision_evaluation_id_v1, signal_age_v1, signal_expiration_receipt_v1,
)
from m3m3.decision.signal_contract_v1 import canonical_digest, canonical_utc, parse_utc
from m3m3.storage.sqlite_bounded_v1 import bounded_chunks_v1, placeholders_v1
from m3m3.storage.sqlite_clean_close_marker_v1 import (
    INTEGRITY_CHECK_FULL, INTEGRITY_CHECK_SKIPPED_CLEAN_CLOSE,
    checkpoint_truncate_ok, consume_clean_close_marker_v1,
    write_clean_close_marker_v1,
)


_TERMINAL_ADMISSION = {
    "LEDGER_COMMITTED": "COMMITTED",
    "FAILED": "FAILED",
    "EXPIRED": "EXPIRED",
    "NOT_ADMITTED_LOAD": "NOT_ADMITTED_LOAD",
}
_TERMINAL = tuple(_TERMINAL_ADMISSION)
_PIPELINE_STATES = frozenset(state.value for state in ShadowDecisionPipelineStateV1)
_TokenKey = tuple[str, str, str]
_WaitingEntry = tuple[int, str]

LEDGER_PENDING_ITEMS_SQL = """SELECT i.* FROM shadow_decision_runtime_item_v1 i
    JOIN shadow_decision_trigger_v1 t USING(trigger_id)
    WHERE i.state='LEDGER_PENDING'
    ORDER BY t.evaluated_at_utc,t.durable_order,t.trigger_kind,t.trigger_id"""

# The schema script also applies this index when an existing store opens.
LEDGER_PENDING_INDEX_SQL = """CREATE INDEX IF NOT EXISTS sdrt_item_ledger_pending
    ON shadow_decision_runtime_item_v1(state) WHERE state='LEDGER_PENDING'"""


SCHEMA_SQL = f"""
CREATE TABLE IF NOT EXISTS shadow_decision_runtime_reconciled_v1 (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    ledger_sequence INTEGER NOT NULL CHECK(ledger_sequence>=0)
);
CREATE TABLE IF NOT EXISTS shadow_decision_runtime_meta_v1 (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    schema_version TEXT NOT NULL,
    policy_fingerprint TEXT NOT NULL,
    runtime_generation INTEGER NOT NULL,
    last_scheduled_token TEXT,
    cycle INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS shadow_decision_trigger_v1 (
    trigger_id TEXT PRIMARY KEY,
    trigger_json TEXT NOT NULL,
    chain TEXT NOT NULL,
    network TEXT NOT NULL,
    token_address TEXT NOT NULL,
    evaluated_at_utc TEXT NOT NULL,
    durable_order INTEGER NOT NULL,
    trigger_kind TEXT NOT NULL,
    source_digest TEXT NOT NULL,
    first_seen_at_utc TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS sdrt_trigger_chronology
    ON shadow_decision_trigger_v1(
        evaluated_at_utc,durable_order,trigger_kind,trigger_id
    );
CREATE TABLE IF NOT EXISTS shadow_decision_runtime_item_v1 (
    evaluation_id TEXT PRIMARY KEY,
    trigger_id TEXT NOT NULL REFERENCES shadow_decision_trigger_v1(trigger_id),
    policy_fingerprint TEXT NOT NULL,
    state TEXT NOT NULL,
    admission_state TEXT NOT NULL,
    attempt_count INTEGER NOT NULL,
    last_error_code TEXT,
    next_retry_at_utc TEXT,
    materialization_digest TEXT,
    fusion_digest TEXT,
    decision_digest TEXT,
    decision_json TEXT,
    risk_digest TEXT,
    ledger_entry_id TEXT,
    expected_ledger_entry_id TEXT,
    expected_content_digest TEXT,
    ledger_content_json TEXT,
    advance_high_water INTEGER CHECK(advance_high_water IN (0,1)),
    late_arrival INTEGER CHECK(late_arrival IN (0,1)),
    generation INTEGER NOT NULL,
    created_at_utc TEXT NOT NULL,
    updated_at_utc TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS sdrt_item_queue
    ON shadow_decision_runtime_item_v1(admission_state,state,next_retry_at_utc);
CREATE INDEX IF NOT EXISTS sdrt_item_trigger ON shadow_decision_runtime_item_v1(trigger_id);
{LEDGER_PENDING_INDEX_SQL};
CREATE TABLE IF NOT EXISTS shadow_decision_runtime_cursor_v1 (
    chain TEXT NOT NULL,
    network TEXT NOT NULL,
    token_address TEXT NOT NULL,
    evaluated_at_utc TEXT NOT NULL,
    durable_order INTEGER NOT NULL,
    trigger_id TEXT NOT NULL,
    evaluation_id TEXT NOT NULL,
    ledger_entry_id TEXT NOT NULL,
    PRIMARY KEY(chain,network,token_address)
);
CREATE TABLE IF NOT EXISTS shadow_decision_publication_frontier_v1 (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    generation INTEGER NOT NULL,
    durable_trigger_count INTEGER NOT NULL,
    max_evaluated_at_utc TEXT,
    max_durable_order INTEGER,
    max_trigger_kind TEXT,
    max_trigger_id TEXT,
    identity_digest TEXT NOT NULL,
    producer_closed_at_utc TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS shadow_decision_publication_closed_trigger_v1 (
    trigger_id TEXT PRIMARY KEY REFERENCES shadow_decision_trigger_v1(trigger_id),
    generation INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS shadow_decision_frontier_lifecycle_v1 (
    source_generation INTEGER NOT NULL,
    identity_digest TEXT NOT NULL,
    lifecycle_state TEXT NOT NULL,
    durable_trigger_count INTEGER NOT NULL,
    missing_trigger_ids_json TEXT NOT NULL,
    final_frozen INTEGER NOT NULL CHECK(final_frozen IN (0,1)),
    first_observed_at_utc TEXT NOT NULL,
    last_observed_at_utc TEXT NOT NULL,
    PRIMARY KEY(source_generation,identity_digest,lifecycle_state)
);
CREATE TABLE IF NOT EXISTS shadow_decision_runtime_telemetry_v1 (
    cycle INTEGER PRIMARY KEY,
    recorded_at_utc TEXT NOT NULL,
    payload_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS shadow_decision_runtime_warning_v1 (
    warning_id TEXT PRIMARY KEY,
    cycle INTEGER NOT NULL,
    recorded_at_utc TEXT NOT NULL,
    code TEXT NOT NULL,
    context_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS sdrt_warning_code_cycle
    ON shadow_decision_runtime_warning_v1(code,cycle);
"""


class ShadowDecisionRuntimeStateErrorV1(RuntimeError):
    pass


def empty_runtime_queue_metrics_v1(limit: int) -> dict[str, int]:
    return {
        "accepted": 0, "admitted": 0, "waiting": 0, "queued": 0,
        "configured_limit": limit, "not_admitted_load": 0,
    }


def read_runtime_blocking_failures_v1(connection: sqlite3.Connection) -> dict[str, int]:
    """Return durable FAILED reasons, including rows with unavailable reason proof."""
    return dict(connection.execute("""
        SELECT COALESCE(last_error_code, 'UNKNOWN'),COUNT(*)
        FROM shadow_decision_runtime_item_v1
        WHERE state='FAILED'
        GROUP BY COALESCE(last_error_code, 'UNKNOWN')
        ORDER BY 1
    """).fetchall())


def read_runtime_queue_metrics_v1(connection: sqlite3.Connection, limit: int) -> dict[str, dict[str, int]]:
    """Read the transactional tally, including the receipts written at intake."""
    result: dict[str, dict[str, int]] = {}
    for chain, state, admission, count in connection.execute(
        """SELECT chain,state,admission_state,item_count
           FROM shadow_decision_runtime_queue_counts_v1 WHERE item_count>0"""
    ):
        terminal_admission = _TERMINAL_ADMISSION.get(state)
        allowed_admissions = ("WAITING", "ADMITTED") if terminal_admission is None else (terminal_admission,)
        if type(count) is not int or state not in _PIPELINE_STATES or admission not in allowed_admissions:
            raise sqlite3.DatabaseError("invalid durable runtime queue tally")
        counts = result.setdefault(chain, empty_runtime_queue_metrics_v1(limit))
        if admission == "NOT_ADMITTED_LOAD":
            counts["not_admitted_load"] += count
        else:
            counts["accepted"] += count
        if admission in ("WAITING", "ADMITTED"):
            counts[admission.lower()] += count
            counts["queued"] += count
    if any(counts["queued"] > limit for counts in result.values()):
        raise sqlite3.DatabaseError("durable runtime queue exceeds its configured limit")
    return result


def validate_signal_expiration_row_v1(
    trigger: ShadowDecisionTriggerV1, row: sqlite3.Row, *,
    policy_fingerprint: str, validity_seconds: int | None,
) -> dict[str, Any]:
    try:
        if validity_seconds is None:
            raise ValueError("expiration requires enabled signal validity")
        receipt = json.loads(row["expiration_json"])
        expected = signal_expiration_receipt_v1(
            trigger, policy_fingerprint=policy_fingerprint,
            assessed_at_utc=row["updated_at_utc"], validity_seconds=validity_seconds,
        )
        attempt = row["attempt_boundary_utc"]
        if (
            row["state"] != "EXPIRED" or row["admission_state"] != "EXPIRED"
            or row["signal_at_utc"] != trigger.evaluated_at_utc
            or row["trigger_id"] != trigger.trigger_id
            or row["evaluation_id"] != expected["evaluation_id"]
            or row["policy_fingerprint"] != policy_fingerprint
            or row["updated_at_utc"] != expected["assessed_at_utc"]
            or row["next_retry_at_utc"] is not None
            or any(row[key] is not None for key in (
                "ledger_entry_id", "expected_ledger_entry_id", "expected_content_digest",
                "ledger_content_json", "advance_high_water", "late_arrival",
            ))
            or row["expiration_digest"] != canonical_digest(expected)
            or canonical_digest(receipt) != row["expiration_digest"]
            or (attempt is None) != (row["attempt_count"] == 0)
            or (attempt is not None and (
                canonical_utc(attempt) != attempt or attempt > expected["assessed_at_utc"]
                or not timedelta(0) <= signal_age_v1(trigger, attempt) <= timedelta(seconds=validity_seconds)
            ))
        ):
            raise ValueError("receipt contradicts runtime state")
        return receipt
    except (IndexError, KeyError, TypeError, ValueError) as error:
        raise ShadowDecisionRuntimeStateErrorV1("invalid expiration receipt") from error


@dataclass(frozen=True)
class ShadowDecisionFrontierReadinessV1:
    source_generation: int
    trigger_ids: tuple[str, ...]
    identity_digest: str
    durable_trigger_count: int
    maximum: tuple[str, int, str, str] | None
    producer_closed_at_utc: str
    missing_trigger_ids: tuple[str, ...] = ()
    final_frozen: bool = False

    @property
    def ready(self) -> bool:
        return not self.missing_trigger_ids


class ShadowDecisionRuntimeStateStoreV1:
    def __init__(
        self, path: str | Path, *, policy_fingerprint: str,
        runtime_policy: ShadowDecisionRuntimePolicyV1,
        synchronous: str = "FULL", journal_mode: str = "WAL",
    ) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.runtime_policy = runtime_policy
        self.policy_fingerprint = policy_fingerprint
        # Consume the clean-close marker before the file is opened or written:
        # a crash after this point can never leave a marker that vouches for
        # a file this process modified.
        skip_integrity_check = consume_clean_close_marker_v1(
            self.path, db_schema_version=SHADOW_DECISION_RUNTIME_SCHEMA_V1,
        )
        self.integrity_check_mode = INTEGRITY_CHECK_FULL
        self._connection = sqlite3.connect(self.path, timeout=30.0, isolation_level=None)
        self._connection.row_factory = sqlite3.Row
        self._connection.execute("PRAGMA busy_timeout=30000")
        if journal_mode not in {"WAL", "MEMORY"}:
            raise ValueError("SQLite journal_mode must be WAL or MEMORY")
        self._connection.execute(f"PRAGMA journal_mode={journal_mode}")
        if synchronous not in {"FULL", "NORMAL", "OFF"}:
            raise ValueError("SQLite synchronous must be FULL, NORMAL or OFF")
        self._connection.execute(f"PRAGMA synchronous={synchronous}")
        self._connection.execute("PRAGMA foreign_keys=ON")
        self._connection.executescript(SCHEMA_SQL)
        columns = {
            row[1] for row in self._connection.execute(
                "PRAGMA table_info(shadow_decision_runtime_item_v1)"
            )
        }
        migrations = {
            "decision_json": "TEXT",
            "expected_ledger_entry_id": "TEXT",
            "expected_content_digest": "TEXT",
            "ledger_content_json": "TEXT",
            "advance_high_water": "INTEGER CHECK(advance_high_water IN (0,1))",
            "late_arrival": "INTEGER CHECK(late_arrival IN (0,1))",
        }
        for name, declaration in migrations.items():
            if name not in columns:
                self._connection.execute(
                    f"ALTER TABLE shadow_decision_runtime_item_v1 ADD COLUMN {name} {declaration}"
                )
        row = self._connection.execute(
            "SELECT * FROM shadow_decision_runtime_meta_v1 WHERE singleton=1"
        ).fetchone()
        if row is not None and (
            row["schema_version"] != SHADOW_DECISION_RUNTIME_SCHEMA_V1
            or row["policy_fingerprint"] != policy_fingerprint
        ):
            self.close()
            raise ShadowDecisionRuntimeStateErrorV1(
                "runtime state policy/schema contradicts startup configuration"
            )
        # Keep optional SQL out of the legacy profiler's static startup inventory.
        if runtime_policy.verified_dispositions_enabled:
            self._ensure_signal_schema(columns)
        if runtime_policy.max_runtime_queued_triggers is not None:
            try:
                if row is not None and self._connection.execute(
                    """SELECT 1 FROM sqlite_master WHERE type='table'
                       AND name='shadow_decision_runtime_queue_counts_v1'"""
                ).fetchone() is None:
                    raise ShadowDecisionRuntimeStateErrorV1("durable runtime queue tally is missing")
                self._ensure_load_schema(columns)
            except BaseException:
                self.close()
                raise
        if row is None:
            self._connection.execute(
                """INSERT INTO shadow_decision_runtime_meta_v1(
                       singleton,schema_version,policy_fingerprint,runtime_generation,
                       last_scheduled_token,cycle
                   ) VALUES(1,?,?,1,NULL,0)""",
                (SHADOW_DECISION_RUNTIME_SCHEMA_V1, policy_fingerprint),
            )
        else:
            self._connection.execute(
                """UPDATE shadow_decision_runtime_meta_v1
                   SET runtime_generation=runtime_generation+1 WHERE singleton=1"""
            )
        if skip_integrity_check:
            self.integrity_check_mode = INTEGRITY_CHECK_SKIPPED_CLEAN_CLOSE
        else:
            integrity = self._connection.execute("PRAGMA integrity_check").fetchone()[0]
            if integrity != "ok":
                self.close()
                raise ShadowDecisionRuntimeStateErrorV1("runtime state integrity check failed")
        try:
            self._rebuild_active_counts()
        except BaseException:
            self.close()
            raise

    def _ensure_signal_schema(self, columns: set[str]) -> None:
        optional = {
            "signal_at_utc": "TEXT", "closed_position": "INTEGER", "attempt_boundary_utc": "TEXT",
            "expiration_json": "TEXT", "expiration_digest": "TEXT",
        }
        for name, declaration in optional.items():
            if name not in columns:
                self._connection.execute(
                    f"ALTER TABLE shadow_decision_runtime_item_v1 ADD COLUMN {name} {declaration}"
                )
        self._connection.executescript("""
            CREATE TABLE IF NOT EXISTS shadow_decision_signal_clock_v1 (
                singleton INTEGER PRIMARY KEY CHECK(singleton=1),
                observed_at_utc TEXT NOT NULL,
                retained_at_utc TEXT
            );
            CREATE UNIQUE INDEX IF NOT EXISTS sdrt_closed_position
                ON shadow_decision_runtime_item_v1(closed_position)
                WHERE closed_position IS NOT NULL;
            CREATE INDEX IF NOT EXISTS sdrt_closed_unresolved
                ON shadow_decision_runtime_item_v1(closed_position)
                WHERE closed_position IS NOT NULL
                  AND state NOT IN ('LEDGER_COMMITTED','EXPIRED');
            CREATE INDEX IF NOT EXISTS sdrt_signal_pending
                ON shadow_decision_runtime_item_v1(signal_at_utc,evaluation_id)
                WHERE signal_at_utc IS NOT NULL
                  AND admission_state IN ('WAITING','ADMITTED')
                  AND state!='LEDGER_PENDING';
            CREATE INDEX IF NOT EXISTS sdrt_expired
                ON shadow_decision_runtime_item_v1(state) WHERE state='EXPIRED';
            CREATE INDEX IF NOT EXISTS sdrt_unclosed_expiration
                ON shadow_decision_runtime_item_v1(evaluation_id)
                WHERE state='EXPIRED' AND closed_position IS NULL;
            CREATE INDEX IF NOT EXISTS sdrt_closed_expiration
                ON shadow_decision_runtime_item_v1(closed_position)
                WHERE state='EXPIRED' AND closed_position IS NOT NULL;
            CREATE INDEX IF NOT EXISTS sdrt_invalid_expiration
                ON shadow_decision_runtime_item_v1(evaluation_id)
                WHERE (state='EXPIRED') != (expiration_json IS NOT NULL)
                   OR (state='EXPIRED') != (expiration_digest IS NOT NULL)
                   OR (state='EXPIRED') != (admission_state='EXPIRED');
        """)

    def _ensure_load_schema(self, columns: set[str]) -> None:
        for name in ("load_rejection_json", "load_rejection_digest"):
            if name not in columns:
                self._connection.execute(f"ALTER TABLE shadow_decision_runtime_item_v1 ADD COLUMN {name} TEXT")
        self._connection.executescript("""
            CREATE TABLE IF NOT EXISTS shadow_decision_runtime_queue_counts_v1 (
                chain TEXT NOT NULL,
                state TEXT NOT NULL,
                admission_state TEXT NOT NULL,
                item_count INTEGER NOT NULL CHECK(item_count>=0),
                retries INTEGER NOT NULL CHECK(retries>=0),
                PRIMARY KEY(chain,state,admission_state)
            );
            CREATE TRIGGER IF NOT EXISTS sdrt_count_insert
            AFTER INSERT ON shadow_decision_runtime_item_v1 BEGIN
                INSERT INTO shadow_decision_runtime_queue_counts_v1
                VALUES ((SELECT chain FROM shadow_decision_trigger_v1 WHERE trigger_id=NEW.trigger_id),
                        NEW.state,NEW.admission_state,1,MAX(NEW.attempt_count-1,0))
                ON CONFLICT(chain,state,admission_state) DO UPDATE SET
                    item_count=item_count+1,retries=retries+excluded.retries;
            END;
            CREATE TRIGGER IF NOT EXISTS sdrt_count_update
            AFTER UPDATE OF state,admission_state,attempt_count ON shadow_decision_runtime_item_v1
            WHEN OLD.state!=NEW.state OR OLD.admission_state!=NEW.admission_state
                OR OLD.attempt_count!=NEW.attempt_count
            BEGIN
                UPDATE shadow_decision_runtime_queue_counts_v1
                SET item_count=item_count-1,retries=retries-MAX(OLD.attempt_count-1,0)
                WHERE chain=(SELECT chain FROM shadow_decision_trigger_v1 WHERE trigger_id=OLD.trigger_id)
                    AND state=OLD.state AND admission_state=OLD.admission_state;
                SELECT CASE WHEN changes()!=1 THEN RAISE(ABORT,'missing runtime queue count') END;
                INSERT INTO shadow_decision_runtime_queue_counts_v1
                VALUES ((SELECT chain FROM shadow_decision_trigger_v1 WHERE trigger_id=NEW.trigger_id),
                        NEW.state,NEW.admission_state,1,MAX(NEW.attempt_count-1,0))
                ON CONFLICT(chain,state,admission_state) DO UPDATE SET
                    item_count=item_count+1,retries=retries+excluded.retries;
            END;
            CREATE INDEX IF NOT EXISTS sdrt_load_closed_unresolved
                ON shadow_decision_runtime_item_v1(closed_position)
                WHERE closed_position IS NOT NULL
                  AND state NOT IN ('LEDGER_COMMITTED','EXPIRED','NOT_ADMITTED_LOAD');
            CREATE INDEX IF NOT EXISTS sdrt_invalid_load_rejection
                ON shadow_decision_runtime_item_v1(evaluation_id)
                WHERE (state='NOT_ADMITTED_LOAD') != (load_rejection_json IS NOT NULL)
                   OR (state='NOT_ADMITTED_LOAD') != (load_rejection_digest IS NOT NULL)
                   OR (state='NOT_ADMITTED_LOAD') != (admission_state='NOT_ADMITTED_LOAD');
            CREATE INDEX IF NOT EXISTS sdrt_last_commit
                ON shadow_decision_runtime_item_v1(updated_at_utc DESC,evaluation_id DESC)
                WHERE state='LEDGER_COMMITTED';
        """)

    def _chain_queued(self, chain: str) -> int:
        return self._connection.execute(
            """SELECT COALESCE(SUM(item_count),0) FROM shadow_decision_runtime_queue_counts_v1
               WHERE chain=? AND admission_state IN ('WAITING','ADMITTED')""",
            (chain,),
        ).fetchone()[0]

    def _load_count_rows(self) -> list[sqlite3.Row]:
        return self._connection.execute(
            """SELECT chain,state,admission_state,item_count,retries
               FROM shadow_decision_runtime_queue_counts_v1 WHERE item_count>0"""
        ).fetchall()

    def verify_load_counts(self) -> None:
        """Reconcile aggregate counts against history at a sealed boundary."""
        if self.runtime_policy.max_runtime_queued_triggers is None:
            return
        exact = self._connection.execute(
            """SELECT t.chain,i.state,i.admission_state,COUNT(*),SUM(MAX(i.attempt_count-1,0))
               FROM shadow_decision_runtime_item_v1 i
               JOIN shadow_decision_trigger_v1 t USING(trigger_id)
               GROUP BY t.chain,i.state,i.admission_state"""
        )
        if {tuple(row) for row in exact} != {tuple(row) for row in self._load_count_rows()}:
            raise ShadowDecisionRuntimeStateErrorV1("runtime queue counters contradict sealed state")

    def queue_metrics_by_chain(self) -> dict[str, dict[str, int]]:
        limit = self.runtime_policy.max_runtime_queued_triggers
        return {} if limit is None else read_runtime_queue_metrics_v1(self._connection, limit)

    def _rebuild_active_counts(self) -> None:
        self.invalidate_waiting_view()
        rows = self._connection.execute(
            """SELECT t.chain,t.network,t.token_address,COUNT(*)
               FROM shadow_decision_runtime_item_v1 i
               JOIN shadow_decision_trigger_v1 t USING(trigger_id)
               WHERE i.admission_state='ADMITTED'
                 AND i.state NOT IN ('LEDGER_COMMITTED','FAILED','EXPIRED','NOT_ADMITTED_LOAD')
               GROUP BY t.chain,t.network,t.token_address"""
        ).fetchall()
        self._active_by_token = {
            (row[0], row[1], row[2]): int(row[3]) for row in rows
        }
        self._active_global = sum(self._active_by_token.values())
        if self.runtime_policy.max_runtime_queued_triggers is not None:
            pending = self._connection.execute(
                """SELECT t.chain,i.admission_state,COUNT(*)
                   FROM shadow_decision_runtime_item_v1 i INDEXED BY sdrt_item_queue
                   JOIN shadow_decision_trigger_v1 t USING(trigger_id)
                   WHERE i.admission_state IN ('WAITING','ADMITTED') GROUP BY 1,2"""
            )
            counts = self.queue_metrics_by_chain()
            if {(r[0], r[1].lower()): r[2] for r in pending} != {
                (chain, name): row[name] for chain, row in counts.items()
                for name in ("waiting", "admitted") if row[name]
            }:
                raise ShadowDecisionRuntimeStateErrorV1("durable runtime pending counts disagree")

    def invalidate_waiting_view(self) -> None:
        """Discard derived queue order; durable rows and active counts own truth."""
        self._waiting_by_token: dict[_TokenKey, deque[_WaitingEntry]] | None = None
        self._waiting_heap: list[tuple[int, _TokenKey]] = []
        self._waiting_heads: set[_TokenKey] = set()
        self._removed_waiting: set[str] = set()

    def _offer_waiting_head(
        self, token: _TokenKey, active_by_token: Mapping[_TokenKey, int] | None = None,
    ) -> None:
        counts = self._active_by_token if active_by_token is None else active_by_token
        if (self._waiting_by_token is not None
                and self._waiting_by_token.get(token)
                and token not in self._waiting_heads
                and not self._waiting_token_full(token, counts)):
            rank, _ = self._waiting_by_token[token][0]
            heapq.heappush(self._waiting_heap, (rank, token))
            self._waiting_heads.add(token)

    def _release_slot(self, token: _TokenKey) -> None:
        self._active_global -= 1
        self._active_by_token[token] -= 1
        if self._active_by_token[token] == 0:
            del self._active_by_token[token]
        self._offer_waiting_head(token)

    def _waiting_token_full(self, token: _TokenKey, counts: Mapping[_TokenKey, int]) -> bool:
        return counts.get(token, 0) >= self.runtime_policy.max_pending_per_token

    def _build_waiting_view(self) -> None:
        # Rank preserves the complete existing SQL order, including trigger_id.
        # Per-token queues are subsequences of that single canonical read.
        rows = self._connection.execute(
            """SELECT i.evaluation_id,t.chain,t.network,t.token_address
               FROM shadow_decision_runtime_item_v1 i
               JOIN shadow_decision_trigger_v1 t USING(trigger_id)
               WHERE i.admission_state='WAITING'
               ORDER BY t.evaluated_at_utc,t.durable_order,t.trigger_kind,t.trigger_id"""
        ).fetchall()
        self._waiting_by_token = {}
        self._waiting_heap = []
        self._waiting_heads = set()
        for rank, row in enumerate(rows):
            token = (row["chain"], row["network"], row["token_address"])
            if token not in self._waiting_by_token:
                self._waiting_by_token[token] = deque()
            self._waiting_by_token[token].append((rank, row["evaluation_id"]))
        for token in self._waiting_by_token:
            self._offer_waiting_head(token)

    @staticmethod
    def _trigger_json(trigger: ShadowDecisionTriggerV1) -> str:
        return json.dumps(
            trigger.to_dict(), sort_keys=True, separators=(",", ":"),
            ensure_ascii=True, allow_nan=False,
        )

    @staticmethod
    def _trigger(row: sqlite3.Row) -> ShadowDecisionTriggerV1:
        return ShadowDecisionTriggerV1.from_dict(json.loads(row["trigger_json"]))

    def _item(self, row: sqlite3.Row) -> ShadowDecisionRuntimeItemV1:
        trigger_row = self._connection.execute(
            "SELECT * FROM shadow_decision_trigger_v1 WHERE trigger_id=?",
            (row["trigger_id"],),
        ).fetchone()
        if trigger_row is None:
            raise ShadowDecisionRuntimeStateErrorV1("runtime item lost its durable trigger")
        return ShadowDecisionRuntimeItemV1(
            row["evaluation_id"], self._trigger(trigger_row),
            row["policy_fingerprint"], ShadowDecisionPipelineStateV1(row["state"]),
            ShadowDecisionAdmissionStateV1(row["admission_state"]),
            int(row["attempt_count"]),
            None if row["last_error_code"] is None else ShadowDecisionFailureCodeV1(
                row["last_error_code"]
            ),
            row["next_retry_at_utc"], row["materialization_digest"],
            row["fusion_digest"], row["decision_digest"],
            None if row["decision_json"] is None else DecisionV1.from_json(
                row["decision_json"]
            ), row["risk_digest"],
            row["ledger_entry_id"], row["expected_ledger_entry_id"],
            row["expected_content_digest"],
            None if row["advance_high_water"] is None else bool(row["advance_high_water"]),
            None if row["late_arrival"] is None else bool(row["late_arrival"]),
            int(row["generation"]), row["created_at_utc"],
            row["updated_at_utc"],
        )

    def get_item(self, evaluation_id: str) -> ShadowDecisionRuntimeItemV1 | None:
        row = self._connection.execute(
            "SELECT * FROM shadow_decision_runtime_item_v1 WHERE evaluation_id=?",
            (evaluation_id,),
        ).fetchone()
        return None if row is None else self._item(row)

    def get_trigger(self, trigger_id: str) -> ShadowDecisionTriggerV1 | None:
        row = self._connection.execute(
            "SELECT * FROM shadow_decision_trigger_v1 WHERE trigger_id=?", (trigger_id,),
        ).fetchone()
        return None if row is None else self._trigger(row)

    def _active_counts(self, token_key: tuple[str, str, str] | None = None) -> int:
        if token_key is None:
            return self._active_global
        return self._active_by_token.get(token_key, 0)

    @staticmethod
    def _schedule_key(token_key: tuple[str, str, str]) -> str:
        return json.dumps(token_key, separators=(",", ":"), ensure_ascii=True)

    def _mark_scheduled(self, evaluation_id: str) -> None:
        row = self._connection.execute(
            """SELECT t.chain,t.network,t.token_address
               FROM shadow_decision_runtime_item_v1 i
               JOIN shadow_decision_trigger_v1 t USING(trigger_id)
               WHERE i.evaluation_id=?""",
            (evaluation_id,),
        ).fetchone()
        if row is None:
            raise ShadowDecisionRuntimeStateErrorV1("runtime item disappeared")
        self._connection.execute(
            """UPDATE shadow_decision_runtime_meta_v1
               SET last_scheduled_token=? WHERE singleton=1""",
            (self._schedule_key((row["chain"], row["network"], row["token_address"])),),
        )

    def admit_trigger(
        self, trigger: ShadowDecisionTriggerV1, *, now_utc: str,
    ) -> ShadowDecisionRuntimeItemV1:
        now = canonical_utc(now_utc)
        evaluation_id = shadow_decision_evaluation_id_v1(
            trigger, policy_fingerprint=self.policy_fingerprint,
        )
        increment_token: tuple[str, str, str] | None = None
        self._connection.execute("BEGIN IMMEDIATE")
        try:
            prior_trigger = self._connection.execute(
                "SELECT trigger_json FROM shadow_decision_trigger_v1 WHERE trigger_id=?",
                (trigger.trigger_id,),
            ).fetchone()
            trigger_json = self._trigger_json(trigger)
            if prior_trigger is None:
                self._connection.execute(
                    """INSERT INTO shadow_decision_trigger_v1(
                           trigger_id,trigger_json,chain,network,token_address,
                           evaluated_at_utc,durable_order,trigger_kind,source_digest,
                           first_seen_at_utc
                       ) VALUES(?,?,?,?,?,?,?,?,?,?)""",
                    (
                        trigger.trigger_id, trigger_json, trigger.chain, trigger.network,
                        trigger.token_address, trigger.evaluated_at_utc,
                        trigger.durable_order, trigger.trigger_kind.value,
                        trigger.source_digest, now,
                    ),
                )
            elif prior_trigger["trigger_json"] != trigger_json:
                raise ShadowDecisionRuntimeStateErrorV1(
                    "durable trigger identity payload contradiction"
                )
            existing = self._connection.execute(
                "SELECT * FROM shadow_decision_runtime_item_v1 WHERE evaluation_id=?",
                (evaluation_id,),
            ).fetchone()
            if existing is None:
                if prior_trigger is not None:
                    raise ShadowDecisionRuntimeStateErrorV1("durable trigger is missing its runtime disposition")
                limit = self.runtime_policy.max_runtime_queued_triggers
                rejection = None
                if limit is not None:
                    queued = self._chain_queued(trigger.chain)
                    if type(queued) is not int or not 0 <= queued <= limit:
                        raise ShadowDecisionRuntimeStateErrorV1("invalid runtime queue depth")
                    if queued == limit:
                        rejection = queued
                admitted = rejection is None and (
                    self._active_counts() < self.runtime_policy.max_pending_global
                    and self._active_counts((
                        trigger.chain, trigger.network, trigger.token_address,
                    ))
                    < self.runtime_policy.max_pending_per_token
                )
                if rejection is not None:
                    state = admission = "NOT_ADMITTED_LOAD"
                else:
                    self.invalidate_waiting_view()
                    state = "PENDING"
                    admission = "ADMITTED" if admitted else "WAITING"
                generation = int(self._connection.execute(
                    "SELECT runtime_generation FROM shadow_decision_runtime_meta_v1 WHERE singleton=1"
                ).fetchone()[0])
                self._connection.execute(
                    """INSERT INTO shadow_decision_runtime_item_v1(
                           evaluation_id,trigger_id,policy_fingerprint,state,
                           admission_state,attempt_count,last_error_code,next_retry_at_utc,
                           materialization_digest,fusion_digest,decision_digest,risk_digest,
                           ledger_entry_id,expected_ledger_entry_id,
                           expected_content_digest,ledger_content_json,
                           advance_high_water,late_arrival,generation,
                           created_at_utc,updated_at_utc
                       ) VALUES(?,?,?,?,?,0,NULL,NULL,NULL,NULL,NULL,NULL,
                                NULL,NULL,NULL,NULL,NULL,NULL,?,?,?)""",
                    (evaluation_id, trigger.trigger_id, self.policy_fingerprint,
                     state, admission, generation, now, now),
                )
                if self.runtime_policy.verified_dispositions_enabled:
                    self._set_signal_time(evaluation_id, trigger.evaluated_at_utc)
                if rejection is not None:
                    self._record_load_rejection(trigger, now, limit, rejection, generation)
                if admitted:
                    increment_token = (
                        trigger.chain, trigger.network, trigger.token_address,
                    )
            self._connection.execute("COMMIT")
        except BaseException:
            if self._connection.in_transaction:
                self._connection.execute("ROLLBACK")
            raise
        if increment_token is not None:
            self._active_global += 1
            self._active_by_token[increment_token] = (
                self._active_by_token.get(increment_token, 0) + 1
            )
        return self.get_item(evaluation_id)

    def _record_load_rejection(self, trigger, now, limit, queued, generation) -> None:
        receipt = load_rejection_receipt_v1(
            trigger, policy_fingerprint=self.policy_fingerprint, assessed_at_utc=now,
            limit=limit, queued_at_admission=queued, generation=generation,
        )
        self._connection.execute(
            """UPDATE shadow_decision_runtime_item_v1
               SET load_rejection_json=?,load_rejection_digest=? WHERE evaluation_id=?""",
            (json.dumps(receipt, sort_keys=True), canonical_digest(receipt), receipt["evaluation_id"]),
        )

    def _set_signal_time(self, evaluation_id: str, evaluated_at_utc: str) -> None:
        self._connection.execute(
            "UPDATE shadow_decision_runtime_item_v1 SET signal_at_utc=? WHERE evaluation_id=?",
            (evaluated_at_utc, evaluation_id),
        )

    def admit_waiting(self, *, now_utc: str) -> int:
        now = canonical_utc(now_utc)
        admitted = 0
        active_global = self._active_global
        active_by_token = dict(self._active_by_token)
        self._connection.execute("BEGIN IMMEDIATE")
        try:
            if self._waiting_by_token is None:
                self._build_waiting_view()
            while self._waiting_heap:
                if active_global >= self.runtime_policy.max_pending_global:
                    break
                _, token_key = heapq.heappop(self._waiting_heap)
                self._waiting_heads.remove(token_key)
                if self._waiting_token_full(token_key, active_by_token):
                    continue
                queue = self._waiting_by_token[token_key]
                _, evaluation_id = queue[0]
                if evaluation_id in self._removed_waiting:
                    self._removed_waiting.remove(evaluation_id)
                    queue.popleft()
                    self._offer_waiting_head(token_key, active_by_token)
                    continue
                changed = self._connection.execute(
                    """UPDATE shadow_decision_runtime_item_v1
                       SET admission_state='ADMITTED',updated_at_utc=?
                       WHERE evaluation_id=? AND admission_state='WAITING'""",
                    (now, evaluation_id),
                ).rowcount
                if changed != 1:
                    raise ShadowDecisionRuntimeStateErrorV1(
                        "waiting admission must update exactly one durable item"
                    )
                queue.popleft()
                admitted += 1
                active_global += 1
                active_by_token[token_key] = active_by_token.get(token_key, 0) + 1
                self._offer_waiting_head(token_key, active_by_token)
            self._connection.execute("COMMIT")
        except BaseException:
            self.invalidate_waiting_view()
            if self._connection.in_transaction:
                self._connection.execute("ROLLBACK")
            raise
        self._active_global = active_global
        self._active_by_token = active_by_token
        return admitted

    def rebalance_canonical_drain_admission(self, *, now_utc: str) -> dict[str, int]:
        """Assign unchanged queue budgets to the oldest canonical prefix.

        Normal hot-path admission is intentionally fair and bounded.  Across
        a long run, later items can therefore hold a token slot while an older
        item remains WAITING.  Canonical publication must stop at that older
        gap.  At the stop barrier there are no in-flight mutations, so the
        scheduler may deterministically reassign (never enlarge) its existing
        admission slots to the oldest durable work.
        """
        self.invalidate_waiting_view()
        now = canonical_utc(now_utc)
        self._connection.execute("BEGIN IMMEDIATE")
        try:
            ledger_pending = int(self._connection.execute(
                "SELECT COUNT(*) FROM shadow_decision_runtime_item_v1 "
                "WHERE state='LEDGER_PENDING'"
            ).fetchone()[0])
            if ledger_pending:
                raise ShadowDecisionRuntimeStateErrorV1(
                    "canonical drain admission requires reconciled ledger state"
                )
            before_admitted = int(self._connection.execute(
                "SELECT COUNT(*) FROM shadow_decision_runtime_item_v1 "
                "WHERE admission_state='ADMITTED' "
                "AND state NOT IN ('LEDGER_COMMITTED','FAILED','EXPIRED','NOT_ADMITTED_LOAD')"
            ).fetchone()[0])
            self._connection.execute(
                "UPDATE shadow_decision_runtime_item_v1 "
                "SET admission_state='WAITING',updated_at_utc=? "
                "WHERE admission_state IN ('WAITING','ADMITTED') "
                "AND state NOT IN ('LEDGER_COMMITTED','FAILED','EXPIRED','NOT_ADMITTED_LOAD')",
                (now,),
            )
            rows = self._connection.execute(
                """SELECT i.evaluation_id,t.chain,t.network,t.token_address
                     FROM shadow_decision_runtime_item_v1 i
                     JOIN shadow_decision_trigger_v1 t USING(trigger_id)
                    WHERE i.admission_state='WAITING'
                    ORDER BY t.evaluated_at_utc,t.durable_order,
                             t.trigger_kind,t.trigger_id"""
            ).fetchall()
            active_global = 0
            active_by_token: dict[tuple[str, str, str], int] = {}
            promoted = 0
            for row in rows:
                if active_global >= self.runtime_policy.max_pending_global:
                    break
                token_key = (row["chain"], row["network"], row["token_address"])
                if active_by_token.get(token_key, 0) \
                        >= self.runtime_policy.max_pending_per_token:
                    continue
                self._connection.execute(
                    "UPDATE shadow_decision_runtime_item_v1 "
                    "SET admission_state='ADMITTED',updated_at_utc=? "
                    "WHERE evaluation_id=? AND admission_state='WAITING'",
                    (now, row["evaluation_id"]),
                )
                promoted += 1
                active_global += 1
                active_by_token[token_key] = active_by_token.get(token_key, 0) + 1
            self._connection.execute("COMMIT")
        except BaseException:
            if self._connection.in_transaction:
                self._connection.execute("ROLLBACK")
            raise
        self._active_global = active_global
        self._active_by_token = active_by_token
        return {
            "before_admitted": before_admitted,
            "after_admitted": promoted,
            "waiting": len(rows) - promoted,
            "global_limit": self.runtime_policy.max_pending_global,
            "per_token_limit": self.runtime_policy.max_pending_per_token,
        }

    def canonical_prefix_waits_for_admission(self) -> bool:
        """Return whether the oldest unpublished closed trigger is unadmitted.

        Fair hot-path admission can hand every slot to later items while the
        head of the closed canonical prefix stays WAITING; publication then
        stalls until the stop barrier.  The caller may only rebalance when no
        ledger effect is in flight.
        """
        ledger_pending = self._connection.execute(
            "SELECT 1 FROM shadow_decision_runtime_item_v1 "
            "WHERE state='LEDGER_PENDING' LIMIT 1"
        ).fetchone()
        if ledger_pending is not None:
            return False
        if self.runtime_policy.verified_dispositions_enabled:
            rows = self._unresolved_closed_signal_rows(1)
            return bool(rows) and rows[0]["admission_state"] == "WAITING" and rows[0]["state"] != "FAILED"
        row = self._connection.execute(
            """SELECT i.admission_state,i.state
                 FROM shadow_decision_publication_closed_trigger_v1 c
                 JOIN shadow_decision_runtime_item_v1 i USING(trigger_id)
                 JOIN shadow_decision_trigger_v1 t USING(trigger_id)
                WHERE i.state NOT IN ('LEDGER_COMMITTED','EXPIRED','NOT_ADMITTED_LOAD')
                ORDER BY t.evaluated_at_utc,t.durable_order,t.trigger_kind,t.trigger_id
                LIMIT 1"""
        ).fetchone()
        return (
            row is not None
            and row["admission_state"] == "WAITING"
            and row["state"] != "FAILED"
        )

    def ready_items(self, *, now_utc: str, limit: int) -> tuple[ShadowDecisionRuntimeItemV1, ...]:
        now = canonical_utc(now_utc)
        validity_enabled = self.runtime_policy.signal_validity_seconds is not None
        rows = self._connection.execute(
            """SELECT i.*,t.chain,t.network,t.token_address,
                      t.evaluated_at_utc AS trigger_time,
                      t.durable_order,t.trigger_kind
               FROM shadow_decision_runtime_item_v1 i
               JOIN shadow_decision_trigger_v1 t USING(trigger_id)
               WHERE i.admission_state='ADMITTED'
                 AND i.state NOT IN ('LEDGER_PENDING','LEDGER_COMMITTED','FAILED','EXPIRED','NOT_ADMITTED_LOAD')
                 AND (i.next_retry_at_utc IS NULL OR i.next_retry_at_utc<=?)
               ORDER BY t.token_address,t.evaluated_at_utc,t.durable_order,
                        t.trigger_kind,t.trigger_id""",
            (now,),
        ).fetchall()
        per_token: dict[tuple[str, str, str], list[sqlite3.Row]] = {}
        for row in rows:
            if validity_enabled and row["trigger_time"] > now:
                continue
            token_key = (row["chain"], row["network"], row["token_address"])
            per_token.setdefault(token_key, []).append(row)
        if not per_token:
            return ()
        last = self._connection.execute(
            "SELECT last_scheduled_token FROM shadow_decision_runtime_meta_v1 WHERE singleton=1"
        ).fetchone()[0]
        tokens = sorted(per_token)
        last_index = next((
            index for index, token in enumerate(tokens)
            if self._schedule_key(token) == last
        ), None)
        if last_index is not None:
            index = last_index + 1
            tokens = tokens[index:] + tokens[:index]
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
        return tuple(self._item(row) for row in selected)

    def closed_ready_items(
        self, *, now_utc: str, limit: int,
    ) -> tuple[ShadowDecisionRuntimeItemV1, ...]:
        """Return only the canonical contiguous prefix declared durable/closed."""
        now = canonical_utc(now_utc)
        rows = self._unresolved_closed_signal_rows(limit) if self.runtime_policy.verified_dispositions_enabled else self._connection.execute(
            """SELECT i.* FROM shadow_decision_publication_closed_trigger_v1 c
               JOIN shadow_decision_runtime_item_v1 i USING(trigger_id)
               JOIN shadow_decision_trigger_v1 t USING(trigger_id)
               WHERE i.state NOT IN ('LEDGER_COMMITTED','EXPIRED','NOT_ADMITTED_LOAD')
               ORDER BY t.evaluated_at_utc,t.durable_order,t.trigger_kind,t.trigger_id
               LIMIT ?""",
            (limit,),
        ).fetchall()
        result: list[ShadowDecisionRuntimeItemV1] = []
        for row in rows:
            if row["state"] in {"FAILED", "LEDGER_PENDING"}:
                break
            if row["admission_state"] != "ADMITTED":
                break
            if row["next_retry_at_utc"] is not None and row["next_retry_at_utc"] > now:
                break
            result.append(self._item(row))
            if len(result) >= limit:
                break
        return tuple(result)

    def signal_pass_boundary(self, requested_at: str) -> str | None:
        """Persist the clock floor and return the effective boundary for this pass."""
        row = self._connection.execute(
            "SELECT * FROM shadow_decision_signal_clock_v1 WHERE singleton=1"
        ).fetchone()
        if row is not None and requested_at < row["observed_at_utc"]:
            return None
        self._connection.execute(
            """INSERT INTO shadow_decision_signal_clock_v1 VALUES(1,?,NULL)
               ON CONFLICT(singleton) DO UPDATE SET observed_at_utc=excluded.observed_at_utc""",
            (requested_at,),
        )
        return requested_at if row is None else row["retained_at_utc"] or requested_at

    def retain_signal_pass(self, boundary: str | None) -> None:
        self._connection.execute(
            """UPDATE shadow_decision_signal_clock_v1 SET retained_at_utc=?
               WHERE singleton=1 AND retained_at_utc IS NOT ?""",
            (boundary, boundary),
        )

    def signal_work_items(
        self, *, now_utc: str, limit: int, canonical: bool,
    ) -> tuple[ShadowDecisionRuntimeItemV1, ...]:
        """Choose bounded work without reading the historical terminal prefix."""
        validity = self.runtime_policy.signal_validity_seconds
        if validity is None:
            raise ShadowDecisionRuntimeStateErrorV1("signal validity is disabled")
        expiry_delta = timedelta(seconds=validity)
        boundary = parse_utc(now_utc)
        cutoff = canonical_utc(
            (max(boundary, datetime.min.replace(tzinfo=timezone.utc) + expiry_delta)
             - expiry_delta).isoformat()
        )
        if not canonical:
            ready = self.ready_items(now_utc=now_utc, limit=limit)
            if len(ready) == limit:
                return ready
            rows = self._connection.execute(
                """SELECT * FROM shadow_decision_runtime_item_v1 INDEXED BY sdrt_signal_pending
                   WHERE signal_at_utc IS NOT NULL AND signal_at_utc<?
                     AND admission_state IN ('WAITING','ADMITTED') AND state!='LEDGER_PENDING'
                   ORDER BY signal_at_utc,evaluation_id LIMIT ?""",
                (cutoff, limit),
            )
            ready_ids = {item.evaluation_id for item in ready}
            stale = tuple(self._item(row) for row in rows if row["evaluation_id"] not in ready_ids)
            return (*ready, *stale[:limit - len(ready)])
        result = []
        for row in self._unresolved_closed_signal_rows(limit):
            if row["state"] in {"FAILED", "LEDGER_PENDING"} or row["signal_at_utc"] > now_utc:
                break
            if row["signal_at_utc"] >= cutoff and (
                row["admission_state"] != "ADMITTED"
                or (row["next_retry_at_utc"] is not None and row["next_retry_at_utc"] > now_utc)
            ):
                break
            result.append(self._item(row))
        return tuple(result)

    def _unresolved_closed_signal_rows(self, limit: int) -> list[sqlite3.Row]:
        if self.runtime_policy.max_runtime_queued_triggers is not None:
            return self._connection.execute(
                """SELECT * FROM shadow_decision_runtime_item_v1 INDEXED BY sdrt_load_closed_unresolved
                   WHERE closed_position IS NOT NULL AND state NOT IN ('LEDGER_COMMITTED','EXPIRED','NOT_ADMITTED_LOAD')
                   ORDER BY closed_position LIMIT ?""", (limit,),
            ).fetchall()
        return self._connection.execute(
            """SELECT * FROM shadow_decision_runtime_item_v1 INDEXED BY sdrt_closed_unresolved
               WHERE closed_position IS NOT NULL AND state NOT IN ('LEDGER_COMMITTED','EXPIRED')
               ORDER BY closed_position LIMIT ?""", (limit,),
        ).fetchall()

    def expire_item(self, item: ShadowDecisionRuntimeItemV1, *, now_utc: str) -> dict[str, Any]:
        validity = self.runtime_policy.signal_validity_seconds
        if validity is None:
            raise ShadowDecisionRuntimeStateErrorV1("signal validity is disabled")
        receipt = signal_expiration_receipt_v1(
            item.trigger, policy_fingerprint=self.policy_fingerprint,
            assessed_at_utc=now_utc, validity_seconds=validity,
        )
        if item.evaluation_id != receipt["evaluation_id"]:
            raise ShadowDecisionRuntimeStateErrorV1("expiration evaluation identity mismatch")
        digest = canonical_digest(receipt)
        self._connection.execute("BEGIN IMMEDIATE")
        try:
            row = self._connection.execute(
                "SELECT * FROM shadow_decision_runtime_item_v1 WHERE evaluation_id=?",
                (item.evaluation_id,),
            ).fetchone()
            if row is not None and row["state"] == "EXPIRED":
                existing = self.expiration_receipt(item.trigger, row)
                self._connection.execute("COMMIT")
                return existing
            changed = self._connection.execute(
                """UPDATE shadow_decision_runtime_item_v1
                   SET state='EXPIRED',admission_state='EXPIRED',next_retry_at_utc=NULL,
                       updated_at_utc=?,expiration_json=?,expiration_digest=?
                   WHERE evaluation_id=? AND policy_fingerprint=?
                     AND admission_state IN ('WAITING','ADMITTED') AND state!='LEDGER_PENDING'
                     AND ledger_entry_id IS NULL AND expected_ledger_entry_id IS NULL
                     AND expected_content_digest IS NULL AND ledger_content_json IS NULL""",
                (receipt["assessed_at_utc"], json.dumps(receipt, sort_keys=True), digest,
                 item.evaluation_id, self.policy_fingerprint),
            ).rowcount
            if changed != 1:
                raise ShadowDecisionRuntimeStateErrorV1("cannot expire resolved or prepared work")
            self._mark_scheduled(item.evaluation_id)
            self._connection.execute("COMMIT")
        except BaseException:
            self._connection.execute("ROLLBACK")
            raise
        if row["admission_state"] == "ADMITTED":
            self._release_slot((item.trigger.chain, item.trigger.network, item.trigger.token_address))
        elif self._waiting_by_token is not None:
            self._removed_waiting.add(item.evaluation_id)
        return receipt

    def expiration_receipt(self, trigger: ShadowDecisionTriggerV1, row: sqlite3.Row) -> dict[str, Any]:
        return validate_signal_expiration_row_v1(
            trigger, row, policy_fingerprint=self.policy_fingerprint,
            validity_seconds=self.runtime_policy.signal_validity_seconds,
        )

    def load_rejection_receipt(self, trigger: ShadowDecisionTriggerV1, row: sqlite3.Row) -> dict[str, Any]:
        try:
            receipt = json.loads(row["load_rejection_json"])
            expected = load_rejection_receipt_v1(
                trigger, policy_fingerprint=self.policy_fingerprint,
                assessed_at_utc=row["created_at_utc"], limit=self.runtime_policy.max_runtime_queued_triggers,
                queued_at_admission=receipt["queued_at_admission"], generation=row["generation"],
            )
            if (
                row["admission_state"] != "NOT_ADMITTED_LOAD" or row["attempt_count"] != 0
                or row["updated_at_utc"] != expected["assessed_at_utc"]
                or row["created_at_utc"] != expected["assessed_at_utc"]
                or row["first_seen_at_utc"] != expected["assessed_at_utc"]
                or any(row[key] is not None for key in (
                    "last_error_code", "next_retry_at_utc", "attempt_boundary_utc", "expiration_json",
                    "expiration_digest", "materialization_digest", "fusion_digest", "decision_digest",
                    "decision_json", "risk_digest", "ledger_entry_id", "expected_ledger_entry_id",
                    "expected_content_digest", "ledger_content_json", "advance_high_water", "late_arrival",
                ))
                or row["load_rejection_digest"] != canonical_digest(expected)
                or canonical_digest(receipt) != row["load_rejection_digest"]
            ):
                raise ValueError("receipt contradicts runtime state")
            return receipt
        except (IndexError, KeyError, TypeError, ValueError) as error:
            raise ShadowDecisionRuntimeStateErrorV1("invalid load rejection receipt") from error

    def signal_replay_rows(
        self, *, canonical: bool, after_position: int = 0, limit: int = -1,
    ) -> tuple[sqlite3.Row, ...]:
        if self._connection.execute(
            """SELECT 1 FROM shadow_decision_runtime_item_v1 INDEXED BY sdrt_invalid_expiration
               WHERE (state='EXPIRED') != (expiration_json IS NOT NULL)
                  OR (state='EXPIRED') != (expiration_digest IS NOT NULL)
                  OR (state='EXPIRED') != (admission_state='EXPIRED') LIMIT 1"""
        ).fetchone() is not None:
            raise ShadowDecisionRuntimeStateErrorV1("missing or disjoint expiration receipt")
        if self.runtime_policy.max_runtime_queued_triggers is not None and self._connection.execute(
            """SELECT 1 FROM shadow_decision_runtime_item_v1 INDEXED BY sdrt_invalid_load_rejection
               WHERE (state='NOT_ADMITTED_LOAD') != (load_rejection_json IS NOT NULL)
                  OR (state='NOT_ADMITTED_LOAD') != (load_rejection_digest IS NOT NULL)
                  OR (state='NOT_ADMITTED_LOAD') != (admission_state='NOT_ADMITTED_LOAD') LIMIT 1"""
        ).fetchone() is not None:
            raise ShadowDecisionRuntimeStateErrorV1("missing or disjoint load rejection receipt")
        if canonical:
            if self._connection.execute(
                """SELECT 1 FROM shadow_decision_runtime_item_v1 INDEXED BY sdrt_unclosed_expiration
                   WHERE state='EXPIRED' AND closed_position IS NULL LIMIT 1"""
            ).fetchone() is not None:
                raise ShadowDecisionRuntimeStateErrorV1("expiration is outside the closed frontier")
            return tuple(self._connection.execute(
                """SELECT i.*,t.trigger_json,t.first_seen_at_utc,c.generation AS closed_generation
                   FROM shadow_decision_runtime_item_v1 i INDEXED BY sdrt_closed_position
                   LEFT JOIN shadow_decision_trigger_v1 t USING(trigger_id)
                   LEFT JOIN shadow_decision_publication_closed_trigger_v1 c USING(trigger_id)
                   WHERE i.closed_position>? ORDER BY i.closed_position LIMIT ?""",
                (after_position, limit),
            ))
        return tuple(self._connection.execute(
            """SELECT i.*,t.trigger_json,t.first_seen_at_utc,NULL AS closed_generation
               FROM shadow_decision_runtime_item_v1 i
               LEFT JOIN shadow_decision_trigger_v1 t USING(trigger_id)"""
        ))

    def signal_clock_floor(self) -> str | None:
        row = self._connection.execute(
            "SELECT observed_at_utc FROM shadow_decision_signal_clock_v1 WHERE singleton=1"
        ).fetchone()
        return None if row is None else row[0]

    def closed_expiration_after(self, position: int) -> bool:
        return self._connection.execute(
            """SELECT 1 FROM shadow_decision_runtime_item_v1 INDEXED BY sdrt_closed_expiration
               WHERE state='EXPIRED' AND closed_position>? LIMIT 1""",
            (position,),
        ).fetchone() is not None

    def signal_frontier_header(self) -> sqlite3.Row | None:
        return self._connection.execute(
            "SELECT * FROM shadow_decision_publication_frontier_v1 WHERE singleton=1"
        ).fetchone()

    def runtime_item_count(self) -> int:
        return int(self._connection.execute("SELECT COUNT(*) FROM shadow_decision_runtime_item_v1").fetchone()[0])

    def attempt_boundary(self, evaluation_id: str) -> str | None:
        row = self._connection.execute(
            "SELECT attempt_boundary_utc FROM shadow_decision_runtime_item_v1 WHERE evaluation_id=?",
            (evaluation_id,),
        ).fetchone()
        return None if row is None else row[0]

    def start_attempt(self, evaluation_id: str, *, now_utc: str) -> None:
        now = canonical_utc(now_utc)
        if self.runtime_policy.verified_dispositions_enabled:
            self._start_signal_attempt(evaluation_id, now)
            return
        self._connection.execute(
            """UPDATE shadow_decision_runtime_item_v1
               SET attempt_count=attempt_count+1,last_error_code=NULL,
                   next_retry_at_utc=NULL,updated_at_utc=? WHERE evaluation_id=?""",
            (now, evaluation_id),
        )

    def _start_signal_attempt(self, evaluation_id: str, now: str) -> None:
        changed = self._connection.execute(
            """UPDATE shadow_decision_runtime_item_v1
               SET attempt_count=attempt_count+1,last_error_code=NULL,
                   next_retry_at_utc=NULL,updated_at_utc=?,attempt_boundary_utc=?
               WHERE evaluation_id=? AND admission_state='ADMITTED'
                 AND state NOT IN ('LEDGER_PENDING','LEDGER_COMMITTED','FAILED','EXPIRED','NOT_ADMITTED_LOAD')""",
            (now, now, evaluation_id),
        ).rowcount
        if changed != 1:
            raise ShadowDecisionRuntimeStateErrorV1("evaluation attempt requires pending admitted work")

    def checkpoint(
        self, evaluation_id: str, *, state: ShadowDecisionPipelineStateV1,
        now_utc: str, materialization_digest: str | None = None,
        fusion_digest: str | None = None, decision_digest: str | None = None,
        risk_digest: str | None = None, decision: DecisionV1 | None = None,
    ) -> None:
        if state in {ShadowDecisionPipelineStateV1.PENDING,
                     ShadowDecisionPipelineStateV1.DEFERRED,
                     ShadowDecisionPipelineStateV1.FAILED,
                     ShadowDecisionPipelineStateV1.EXPIRED,
                     ShadowDecisionPipelineStateV1.NOT_ADMITTED_LOAD,
                     ShadowDecisionPipelineStateV1.LEDGER_PENDING,
                     ShadowDecisionPipelineStateV1.LEDGER_COMMITTED}:
            raise ValueError("checkpoint requires a nonterminal pipeline stage")
        values = {
            "materialization_digest": materialization_digest,
            "fusion_digest": fusion_digest, "decision_digest": decision_digest,
            "risk_digest": risk_digest,
        }
        decision_json = None
        if decision is not None:
            if not isinstance(decision, DecisionV1):
                raise ValueError("checkpoint decision must be DecisionV1")
            decision.validate_digest()
            if decision_digest != decision.decision_digest:
                raise ValueError("checkpoint decision payload/digest mismatch")
            decision_payload = decision.to_dict()
            decision_payload.pop("observability", None)
            decision_json = json.dumps(
                decision_payload, sort_keys=True, separators=(",", ":"),
                ensure_ascii=True, allow_nan=False,
            )
            values["decision_json"] = decision_json
        existing = self._connection.execute(
            "SELECT * FROM shadow_decision_runtime_item_v1 WHERE evaluation_id=?",
            (evaluation_id,),
        ).fetchone()
        if existing is None or existing["state"] in {"EXPIRED", "NOT_ADMITTED_LOAD"}:
            raise ShadowDecisionRuntimeStateErrorV1("runtime item disappeared")
        for name, value in values.items():
            if value is not None and existing[name] is not None and existing[name] != value:
                raise ShadowDecisionRuntimeStateErrorV1(
                    f"durable {name} checkpoint contradiction"
                )
        assignments = ["state=?", "updated_at_utc=?"]
        parameters: list[Any] = [state.value, canonical_utc(now_utc)]
        for name, value in values.items():
            if value is not None:
                assignments.append(f"{name}=?")
                parameters.append(value)
        parameters.append(evaluation_id)
        self._connection.execute(
            f"UPDATE shadow_decision_runtime_item_v1 SET {','.join(assignments)} WHERE evaluation_id=?",
            tuple(parameters),
        )

    def prepare_ledger(
        self, evaluation_id: str, *, ledger_entry_id: str,
        content: dict[str, Any], content_digest: str, now_utc: str,
        allow_failed_recovery: bool = False,
    ) -> ShadowDecisionRuntimeItemV1:
        """Durably prepare one exact ledger effect before touching the ledger DB."""
        now = canonical_utc(now_utc)
        encoded = json.dumps(
            content, sort_keys=True, separators=(",", ":"), ensure_ascii=True,
            allow_nan=False,
        )
        if canonical_digest(content) != content_digest:
            raise ShadowDecisionRuntimeStateErrorV1(
                "ledger prepare content digest mismatch"
            )
        self._connection.execute("BEGIN IMMEDIATE")
        try:
            row = self._connection.execute(
                """SELECT i.*,t.chain,t.network,t.token_address,t.evaluated_at_utc,
                          t.durable_order,t.trigger_id
                   FROM shadow_decision_runtime_item_v1 i
                   JOIN shadow_decision_trigger_v1 t USING(trigger_id)
                   WHERE evaluation_id=?""",
                (evaluation_id,),
            ).fetchone()
            if row is None:
                raise ShadowDecisionRuntimeStateErrorV1("runtime item disappeared")
            if row["state"] == "LEDGER_COMMITTED":
                if (
                    row["ledger_entry_id"] != ledger_entry_id
                    or row["expected_ledger_entry_id"] != ledger_entry_id
                    or row["expected_content_digest"] != content_digest
                    or row["ledger_content_json"] != encoded
                ):
                    raise ShadowDecisionRuntimeStateErrorV1(
                        "committed ledger prepare contradiction"
                    )
                self._connection.execute("COMMIT")
                return self.get_item(evaluation_id)
            if row["state"] == "FAILED" and not allow_failed_recovery:
                raise ShadowDecisionRuntimeStateErrorV1(
                    "failed item cannot prepare a new ledger effect"
                )
            if row["state"] in {"EXPIRED", "NOT_ADMITTED_LOAD"}:
                raise ShadowDecisionRuntimeStateErrorV1("unevaluated terminal item cannot prepare a ledger effect")
            if (self.runtime_policy.max_runtime_queued_triggers is not None
                    and row["admission_state"] != "ADMITTED"):
                raise ShadowDecisionRuntimeStateErrorV1("ledger prepare requires a reserved admission slot")
            existing_prepare = (
                row["expected_ledger_entry_id"], row["expected_content_digest"],
                row["ledger_content_json"],
            )
            expected_prepare = (ledger_entry_id, content_digest, encoded)
            if any(value is not None for value in existing_prepare) \
                    and existing_prepare != expected_prepare:
                raise ShadowDecisionRuntimeStateErrorV1(
                    "durable ledger prepare contradiction"
                )
            cursor = self._connection.execute(
                """SELECT * FROM shadow_decision_runtime_cursor_v1
                   WHERE chain=? AND network=? AND token_address=?""",
                (row["chain"], row["network"], row["token_address"]),
            ).fetchone()
            new_key = (row["evaluated_at_utc"], int(row["durable_order"]), row["trigger_id"])
            old_key = None if cursor is None else (
                cursor["evaluated_at_utc"], int(cursor["durable_order"]),
                cursor["trigger_id"],
            )
            if old_key == new_key and cursor["evaluation_id"] != evaluation_id:
                raise ShadowDecisionRuntimeStateErrorV1(
                    "high-water identity contradiction"
                )
            advance = old_key is None or new_key > old_key
            late = old_key is not None and new_key < old_key
            was_active = (
                row["admission_state"] == "ADMITTED" and row["state"] not in _TERMINAL
            )
            if row["admission_state"] != "ADMITTED":
                self.invalidate_waiting_view()
            self._connection.execute(
                """UPDATE shadow_decision_runtime_item_v1 SET
                       state='LEDGER_PENDING',admission_state='ADMITTED',
                       ledger_entry_id=NULL,expected_ledger_entry_id=?,
                       expected_content_digest=?,ledger_content_json=?,
                       advance_high_water=?,late_arrival=?,last_error_code=NULL,
                       next_retry_at_utc=NULL,updated_at_utc=?
                   WHERE evaluation_id=?""",
                (ledger_entry_id, content_digest, encoded, int(advance), int(late),
                 now, evaluation_id),
            )
            self._connection.execute("COMMIT")
        except BaseException:
            if self._connection.in_transaction:
                self._connection.execute("ROLLBACK")
            raise
        if not was_active:
            token = (row["chain"], row["network"], row["token_address"])
            self._active_global += 1
            self._active_by_token[token] = self._active_by_token.get(token, 0) + 1
        return self.get_item(evaluation_id)

    def reconciled_ledger_sequence(self) -> int:
        """Ledger sequence up to which entries are known to be linked here."""
        row = self._connection.execute(
            "SELECT ledger_sequence FROM shadow_decision_runtime_reconciled_v1 WHERE singleton=1"
        ).fetchone()
        return 0 if row is None else int(row[0])

    def set_reconciled_ledger_sequence(self, sequence: int) -> None:
        if sequence == self.reconciled_ledger_sequence():
            return
        self._connection.execute(
            "INSERT OR REPLACE INTO shadow_decision_runtime_reconciled_v1(singleton,ledger_sequence) VALUES(1,?)",
            (int(sequence),),
        )

    def known_trigger_ids(self) -> frozenset[str]:
        return frozenset(row[0] for row in self._connection.execute(
            "SELECT trigger_id FROM shadow_decision_trigger_v1"
        ))

    def ledger_pending_items(self) -> tuple[ShadowDecisionRuntimeItemV1, ...]:
        return tuple(self._item(row) for row in self._connection.execute(LEDGER_PENDING_ITEMS_SQL))

    def prepared_content(self, evaluation_id: str) -> dict[str, Any]:
        row = self._connection.execute(
            """SELECT state,ledger_content_json FROM shadow_decision_runtime_item_v1
               WHERE evaluation_id=?""", (evaluation_id,),
        ).fetchone()
        if row is None or row["state"] != "LEDGER_PENDING" \
                or row["ledger_content_json"] is None:
            raise ShadowDecisionRuntimeStateErrorV1(
                "ledger pending item has no durable content"
            )
        return json.loads(row["ledger_content_json"])

    def link_ledger(
        self, evaluation_id: str, *, ledger_entry_id: str, content_digest: str,
        now_utc: str, _failpoint: str | None = None,
    ) -> None:
        """Link an already verified ledger entry and advance only monotonic HWM."""
        now = canonical_utc(now_utc)
        self._connection.execute("BEGIN IMMEDIATE")
        try:
            row = self._connection.execute(
                """SELECT i.*,t.chain,t.network,t.token_address,t.evaluated_at_utc,
                          t.durable_order,t.trigger_id
                   FROM shadow_decision_runtime_item_v1 i
                   JOIN shadow_decision_trigger_v1 t USING(trigger_id)
                   WHERE evaluation_id=?""", (evaluation_id,),
            ).fetchone()
            if row is None:
                raise ShadowDecisionRuntimeStateErrorV1("runtime item disappeared")
            if row["state"] == "LEDGER_COMMITTED":
                if row["ledger_entry_id"] != ledger_entry_id:
                    raise ShadowDecisionRuntimeStateErrorV1(
                        "committed ledger link contradiction"
                    )
                self._connection.execute("COMMIT")
                return
            if row["state"] != "LEDGER_PENDING" or (
                row["expected_ledger_entry_id"] != ledger_entry_id
                or row["expected_content_digest"] != content_digest
            ):
                raise ShadowDecisionRuntimeStateErrorV1(
                    "ledger link does not match durable prepare"
                )
            cursor = self._connection.execute(
                """SELECT * FROM shadow_decision_runtime_cursor_v1
                   WHERE chain=? AND network=? AND token_address=?""",
                (row["chain"], row["network"], row["token_address"]),
            ).fetchone()
            new_key = (row["evaluated_at_utc"], int(row["durable_order"]), row["trigger_id"])
            old_key = None if cursor is None else (
                cursor["evaluated_at_utc"], int(cursor["durable_order"]),
                cursor["trigger_id"],
            )
            if old_key == new_key and cursor["evaluation_id"] != evaluation_id:
                raise ShadowDecisionRuntimeStateErrorV1(
                    "high-water identity contradiction"
                )
            if old_key is None or new_key > old_key:
                self._connection.execute(
                    """INSERT INTO shadow_decision_runtime_cursor_v1(
                           chain,network,token_address,evaluated_at_utc,durable_order,
                           trigger_id,evaluation_id,ledger_entry_id
                       ) VALUES(?,?,?,?,?,?,?,?)
                       ON CONFLICT(chain,network,token_address) DO UPDATE SET
                           evaluated_at_utc=excluded.evaluated_at_utc,
                           durable_order=excluded.durable_order,
                           trigger_id=excluded.trigger_id,
                           evaluation_id=excluded.evaluation_id,
                           ledger_entry_id=excluded.ledger_entry_id""",
                    (row["chain"], row["network"], row["token_address"],
                     row["evaluated_at_utc"], row["durable_order"], row["trigger_id"],
                     evaluation_id, ledger_entry_id),
                )
            self._connection.execute(
                """UPDATE shadow_decision_runtime_item_v1 SET
                       state='LEDGER_COMMITTED',admission_state='COMMITTED',
                       ledger_entry_id=?,last_error_code=NULL,next_retry_at_utc=NULL,
                       updated_at_utc=? WHERE evaluation_id=?""",
                (ledger_entry_id, now, evaluation_id),
            )
            self._mark_scheduled(evaluation_id)
            if _failpoint == "AFTER_LINK_BEFORE_COMMIT":
                raise ShadowDecisionRuntimeCrashV1(_failpoint)
            self._connection.execute("COMMIT")
        except BaseException:
            if self._connection.in_transaction:
                self._connection.execute("ROLLBACK")
            raise
        if row["admission_state"] == "ADMITTED" and row["state"] not in _TERMINAL:
            self._release_slot((row["chain"], row["network"], row["token_address"]))

    def defer(
        self, evaluation_id: str, *, code: ShadowDecisionFailureCodeV1,
        next_retry_at_utc: str, now_utc: str,
    ) -> None:
        self._connection.execute(
            """UPDATE shadow_decision_runtime_item_v1 SET
                   state='DEFERRED',last_error_code=?,next_retry_at_utc=?,updated_at_utc=?
               WHERE evaluation_id=? AND state NOT IN ('EXPIRED','NOT_ADMITTED_LOAD')""",
            (code.value, canonical_utc(next_retry_at_utc), canonical_utc(now_utc),
             evaluation_id),
        )
        self._mark_scheduled(evaluation_id)

    def fail(
        self, evaluation_id: str, *, code: ShadowDecisionFailureCodeV1,
        now_utc: str,
    ) -> None:
        row = self._connection.execute(
            """SELECT i.state,i.admission_state,t.chain,t.network,t.token_address
               FROM shadow_decision_runtime_item_v1 i
               JOIN shadow_decision_trigger_v1 t USING(trigger_id)
               WHERE evaluation_id=?""",
            (evaluation_id,),
        ).fetchone()
        if (self.runtime_policy.max_runtime_queued_triggers is not None
                and row is not None and row["state"] == "LEDGER_PENDING"):
            raise ShadowDecisionRuntimeStateErrorV1("prepared ledger work must reconcile before releasing capacity")
        changed = self._connection.execute(
            """UPDATE shadow_decision_runtime_item_v1 SET
                   state='FAILED',admission_state='FAILED',last_error_code=?,
                   next_retry_at_utc=NULL,updated_at_utc=?
               WHERE evaluation_id=? AND state NOT IN ('LEDGER_COMMITTED','FAILED','EXPIRED','NOT_ADMITTED_LOAD')""",
            (code.value, canonical_utc(now_utc), evaluation_id),
        ).rowcount
        if changed and row is not None and row["admission_state"] == "ADMITTED":
            self._release_slot((row["chain"], row["network"], row["token_address"]))
        if changed and row is not None and row["admission_state"] == "WAITING":
            self.invalidate_waiting_view()
        if changed:
            self._mark_scheduled(evaluation_id)

    def next_cycle(self) -> int:
        self._connection.execute(
            "UPDATE shadow_decision_runtime_meta_v1 SET cycle=cycle+1 WHERE singleton=1"
        )
        return int(self._connection.execute(
            "SELECT cycle FROM shadow_decision_runtime_meta_v1 WHERE singleton=1"
        ).fetchone()[0])

    def current_cycle(self) -> int:
        return int(self._connection.execute(
            "SELECT cycle FROM shadow_decision_runtime_meta_v1 WHERE singleton=1"
        ).fetchone()[0])

    def _queue_state_totals(self) -> tuple[dict[str, int], dict[str, int], int]:
        states: dict[str, int] = {}
        admission: dict[str, int] = {}
        retries = 0
        for row in self._load_count_rows():
            states[row["state"]] = states.get(row["state"], 0) + row["item_count"]
            admission[row["admission_state"]] = admission.get(row["admission_state"], 0) + row["item_count"]
            retries += row["retries"]
        return states, admission, retries

    def stats(self, *, now_utc: str, token_maps: bool = True) -> dict[str, Any]:
        if self.runtime_policy.max_runtime_queued_triggers is not None:
            return self._capped_stats(now_utc=now_utc, token_maps=token_maps)
        now = canonical_utc(now_utc)
        state_counts = {row[0]: int(row[1]) for row in self._connection.execute(
            "SELECT state,COUNT(*) FROM shadow_decision_runtime_item_v1 GROUP BY state"
        )}
        admission = {row[0]: int(row[1]) for row in self._connection.execute(
            "SELECT admission_state,COUNT(*) FROM shadow_decision_runtime_item_v1 GROUP BY admission_state"
        )}
        oldest = self._connection.execute(
            """SELECT MIN(t.evaluated_at_utc) FROM shadow_decision_runtime_item_v1 i
               JOIN shadow_decision_trigger_v1 t USING(trigger_id)
               WHERE i.state NOT IN ('LEDGER_COMMITTED','FAILED','EXPIRED')"""
        ).fetchone()[0]
        oldest_age = 0.0 if oldest is None else max(
            0.0, (parse_utc(now) - parse_utc(oldest)).total_seconds(),
        )
        per_token: dict[str, int] = {}
        per_token_queue: dict[str, dict[str, int]] = {}
        if token_maps:
            per_token = {row[0]: int(row[1]) for row in self._connection.execute(
                """SELECT t.token_address,COUNT(*) FROM shadow_decision_runtime_item_v1 i
                   JOIN shadow_decision_trigger_v1 t USING(trigger_id)
                   WHERE i.state='LEDGER_COMMITTED' GROUP BY t.token_address"""
            )}
            for row in self._connection.execute(
                """SELECT t.chain,t.network,t.token_address,i.admission_state,COUNT(*)
                   FROM shadow_decision_runtime_item_v1 i
                   JOIN shadow_decision_trigger_v1 t USING(trigger_id)
                   GROUP BY t.chain,t.network,t.token_address,i.admission_state
                   ORDER BY t.chain,t.network,t.token_address,i.admission_state"""
            ):
                key = self._schedule_key((row[0], row[1], row[2]))
                per_token_queue.setdefault(key, {})[row[3]] = int(row[4])
        return {
            "triggers_seen": int(self._connection.execute(
                "SELECT COUNT(*) FROM shadow_decision_trigger_v1"
            ).fetchone()[0]),
            "evaluations_total": int(self._connection.execute(
                "SELECT COUNT(*) FROM shadow_decision_runtime_item_v1"
            ).fetchone()[0]),
            "states": state_counts, "admission": admission,
            "pending": sum(count for state, count in state_counts.items() if state not in _TERMINAL),
            "retries": int(self._connection.execute(
                "SELECT COALESCE(SUM(MAX(attempt_count-1,0)),0) FROM shadow_decision_runtime_item_v1"
            ).fetchone()[0]),
            "failures": state_counts.get("FAILED", 0),
            "oldest_pending_age_seconds": oldest_age,
            **({
                "per_token_evaluations": dict(sorted(per_token.items())),
                "per_token_queue": per_token_queue,
            } if token_maps else {}),
        }

    def token_queue_summary(self, *, per_token_limit: int) -> dict[str, int]:
        """Bounded per-token summary (constant size whatever the token count)."""
        if self.runtime_policy.max_runtime_queued_triggers is not None:
            return self._pending_token_queue_summary(per_token_limit)
        row = self._connection.execute(
            """SELECT COUNT(*),
                      COALESCE(SUM(w>0),0),
                      COALESCE(SUM(w>0 AND a>=?),0),
                      COALESCE(MAX(a),0),COALESCE(MAX(w),0),
                      COALESCE(SUM(c>0),0),COALESCE(MAX(c),0)
               FROM (SELECT SUM(i.admission_state='WAITING') AS w,
                            SUM(i.admission_state='ADMITTED') AS a,
                            SUM(i.state='LEDGER_COMMITTED') AS c
                     FROM shadow_decision_runtime_item_v1 i
                     JOIN shadow_decision_trigger_v1 t USING(trigger_id)
                     GROUP BY t.chain,t.network,t.token_address)""",
            (per_token_limit,),
        ).fetchone()
        return {
            "tokens": int(row[0]), "tokens_throttled": int(row[1]),
            "tokens_paused": int(row[2]), "max_admitted_per_token": int(row[3]),
            "max_waiting_per_token": int(row[4]), "tokens_evaluated": int(row[5]),
            "max_evaluations_per_token": int(row[6]),
        }

    def compact_stats(
        self, *, now_utc: str,
        last_committed: Mapping[str, str] | None = None,
    ) -> dict[str, Any]:
        """Return the state required by a drain without full telemetry maps.

        Per-token telemetry is useful during normal operation, but rebuilding
        it on every replay batch turns an otherwise bounded replay into work
        proportional to the entire history on every cycle.
        """
        if self.runtime_policy.max_runtime_queued_triggers is not None:
            return self._capped_stats(now_utc=now_utc, last_committed=last_committed, compact=True)
        now = canonical_utc(now_utc)
        states = {row[0]: int(row[1]) for row in self._connection.execute(
            "SELECT state,COUNT(*) FROM shadow_decision_runtime_item_v1 GROUP BY state"
        )}
        oldest = self._connection.execute(
            """SELECT MIN(t.evaluated_at_utc) FROM shadow_decision_runtime_item_v1 i
               JOIN shadow_decision_trigger_v1 t USING(trigger_id)
               WHERE i.state NOT IN ('LEDGER_COMMITTED','FAILED','EXPIRED')"""
        ).fetchone()[0]
        row = None
        if last_committed is None:
            row = self._connection.execute(
                """SELECT evaluation_id,trigger_id,ledger_entry_id
                     FROM shadow_decision_runtime_item_v1
                    WHERE state='LEDGER_COMMITTED'
                    ORDER BY updated_at_utc DESC,evaluation_id DESC LIMIT 1"""
            ).fetchone()
        return {
            "triggers_seen": int(self._connection.execute(
                "SELECT COUNT(*) FROM shadow_decision_trigger_v1"
            ).fetchone()[0]),
            "states": states,
            "pending": sum(
                count for state, count in states.items() if state not in _TERMINAL
            ),
            "failed": states.get("FAILED", 0),
            "blocking_failures_by_code": read_runtime_blocking_failures_v1(self._connection)
            if states.get("FAILED") else {},
            **({"expired": states.get("EXPIRED", 0)}
               if self.runtime_policy.signal_validity_seconds is not None else {}),
            "ledger_pending": states.get("LEDGER_PENDING", 0),
            "oldest_pending_age_seconds": 0.0 if oldest is None else max(
                0.0, (parse_utc(now) - parse_utc(oldest)).total_seconds(),
            ),
            "last_committed": (
                dict(last_committed) if last_committed is not None
                else None if row is None else {
                    "evaluation_id": row[0], "trigger_id": row[1],
                    "ledger_entry_id": row[2],
                }
            ),
        }

    def _capped_stats(
        self, *, now_utc: str, token_maps: bool = False, compact: bool = False,
        last_committed: Mapping[str, str] | None = None,
    ) -> dict[str, Any]:
        now = canonical_utc(now_utc)
        states, admission, retries = self._queue_state_totals()
        queues = self.queue_metrics_by_chain()
        pending = sum(row["queued"] for row in queues.values())
        oldest = self._connection.execute(
            """SELECT MIN(t.evaluated_at_utc) FROM shadow_decision_runtime_item_v1 i
               INDEXED BY sdrt_item_queue JOIN shadow_decision_trigger_v1 t USING(trigger_id)
               WHERE i.admission_state IN ('WAITING','ADMITTED')"""
        ).fetchone()[0]
        result = {
            "triggers_seen": sum(states.values()),
            "states": states, "pending": pending, "runtime_queue": queues,
            "oldest_pending_age_seconds": 0.0 if oldest is None else max(
                0.0, (parse_utc(now) - parse_utc(oldest)).total_seconds(),
            ),
        }
        if compact:
            if last_committed is None:
                row = self._connection.execute(
                    """SELECT evaluation_id,trigger_id,ledger_entry_id
                       FROM shadow_decision_runtime_item_v1 INDEXED BY sdrt_last_commit
                       WHERE state='LEDGER_COMMITTED'
                       ORDER BY updated_at_utc DESC,evaluation_id DESC LIMIT 1"""
                ).fetchone()
                last_committed = None if row is None else dict(row)
            return {
                **result, "last_committed": last_committed,
                "failed": states.get("FAILED", 0), "ledger_pending": states.get("LEDGER_PENDING", 0),
                "blocking_failures_by_code": read_runtime_blocking_failures_v1(self._connection)
                if states.get("FAILED") else {},
                **({"expired": states.get("EXPIRED", 0)}
                   if self.runtime_policy.signal_validity_seconds is not None else {}),
            }
        per_token: dict[str, int] = {}
        per_token_queue: dict[str, dict[str, int]] = {}
        if token_maps:
            per_token = {row[0]: int(row[1]) for row in self._connection.execute(
                """SELECT t.token_address,COUNT(*) FROM shadow_decision_runtime_item_v1 i
                   JOIN shadow_decision_trigger_v1 t USING(trigger_id)
                   WHERE i.state='LEDGER_COMMITTED' GROUP BY t.token_address"""
            )}
            for row in self._connection.execute(
                """SELECT t.chain,t.network,t.token_address,i.admission_state,COUNT(*)
                   FROM shadow_decision_runtime_item_v1 i
                   JOIN shadow_decision_trigger_v1 t USING(trigger_id)
                   GROUP BY t.chain,t.network,t.token_address,i.admission_state
                   ORDER BY t.chain,t.network,t.token_address,i.admission_state"""
            ):
                key = self._schedule_key((row[0], row[1], row[2]))
                per_token_queue.setdefault(key, {})[row[3]] = int(row[4])
        result.update(
            evaluations_total=sum(row["accepted"] for row in queues.values()),
            admission=admission, retries=retries, failures=states.get("FAILED", 0),
        )
        if token_maps:
            result.update(per_token_evaluations=dict(sorted(per_token.items())), per_token_queue=per_token_queue)
        return result

    def _pending_token_queue_summary(self, per_token_limit: int) -> dict[str, int]:
        row = self._connection.execute(
            """SELECT COUNT(*),COALESCE(SUM(w>0),0),COALESCE(SUM(w>0 AND a>=?),0),
                      COALESCE(MAX(a),0),COALESCE(MAX(w),0)
               FROM (SELECT SUM(i.admission_state='WAITING') AS w,
                            SUM(i.admission_state='ADMITTED') AS a
                     FROM shadow_decision_runtime_item_v1 i INDEXED BY sdrt_item_queue
                     JOIN shadow_decision_trigger_v1 t USING(trigger_id)
                     WHERE i.admission_state IN ('WAITING','ADMITTED')
                     GROUP BY t.chain,t.network,t.token_address)""",
            (per_token_limit,),
        ).fetchone()
        return dict(zip(
            ("tokens", "tokens_throttled", "tokens_paused", "max_admitted_per_token", "max_waiting_per_token"),
            row,
        ))

    def pending_count(self) -> int:
        """Return only the blocking count needed before a replay batch."""
        if self.runtime_policy.max_runtime_queued_triggers is not None:
            return sum(row["queued"] for row in self.queue_metrics_by_chain().values())
        return int(self._connection.execute(
            "SELECT COUNT(*) FROM shadow_decision_runtime_item_v1 "
            "WHERE state NOT IN ('LEDGER_COMMITTED','FAILED','EXPIRED','NOT_ADMITTED_LOAD')"
        ).fetchone()[0])

    def append_telemetry(self, *, cycle: int, recorded_at_utc: str, payload: dict) -> None:
        serialized = json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False)
        existing = self._connection.execute(
            "SELECT payload_json FROM shadow_decision_runtime_telemetry_v1 WHERE cycle=?",
            (cycle,),
        ).fetchone()
        if existing is not None and existing[0] != serialized:
            raise ShadowDecisionRuntimeStateErrorV1("telemetry cycle contradiction")
        self._connection.execute(
            """INSERT OR IGNORE INTO shadow_decision_runtime_telemetry_v1(
                   cycle,recorded_at_utc,payload_json) VALUES(?,?,?)""",
            (cycle, canonical_utc(recorded_at_utc), serialized),
        )

    def append_warning(
        self, *, warning_id: str, cycle: int, recorded_at_utc: str,
        code: ShadowDecisionHealthWarningCodeV1, context: dict,
    ) -> None:
        self._connection.execute(
            """INSERT OR IGNORE INTO shadow_decision_runtime_warning_v1(
                   warning_id,cycle,recorded_at_utc,code,context_json) VALUES(?,?,?,?,?)""",
            (warning_id, cycle, canonical_utc(recorded_at_utc), code.value,
             json.dumps(context, sort_keys=True, separators=(",", ":"), allow_nan=False)),
        )

    def telemetry(self) -> tuple[dict, ...]:
        return tuple(json.loads(row[0]) for row in self._connection.execute(
            "SELECT payload_json FROM shadow_decision_runtime_telemetry_v1 ORDER BY cycle"
        ))

    def warnings(self) -> tuple[dict, ...]:
        return tuple({
            "warning_id": row[0], "cycle": row[1], "recorded_at_utc": row[2],
            "code": row[3], "context": json.loads(row[4]),
        } for row in self._connection.execute(
            """SELECT warning_id,cycle,recorded_at_utc,code,context_json
               FROM shadow_decision_runtime_warning_v1 ORDER BY cycle,warning_id"""
        ))

    def cursors(self) -> tuple[dict[str, Any], ...]:
        return tuple(dict(row) for row in self._connection.execute(
            """SELECT chain,network,token_address,evaluated_at_utc,durable_order,
                      trigger_id,evaluation_id,ledger_entry_id
               FROM shadow_decision_runtime_cursor_v1
               ORDER BY chain,network,token_address"""
        ))

    def all_items(self) -> tuple[ShadowDecisionRuntimeItemV1, ...]:
        return tuple(self._item(row) for row in self._connection.execute(
            "SELECT * FROM shadow_decision_runtime_item_v1 ORDER BY evaluation_id"
        ))

    def all_triggers(self) -> tuple[ShadowDecisionTriggerV1, ...]:
        return tuple(self._trigger(row) for row in self._connection.execute(
            """SELECT * FROM shadow_decision_trigger_v1
               ORDER BY evaluated_at_utc,durable_order,trigger_kind,trigger_id"""
        ))

    def _record_frontier_lifecycle(
        self, *, source_generation: int, identity_digest: str,
        lifecycle_state: str, durable_trigger_count: int,
        missing_trigger_ids: tuple[str, ...], final_frozen: bool,
        observed_at_utc: str,
    ) -> None:
        observed = canonical_utc(observed_at_utc)
        missing = json.dumps(tuple(sorted(missing_trigger_ids)), separators=(",", ":"))
        self._connection.execute(
            """INSERT INTO shadow_decision_frontier_lifecycle_v1(
                   source_generation,identity_digest,lifecycle_state,
                   durable_trigger_count,missing_trigger_ids_json,final_frozen,
                   first_observed_at_utc,last_observed_at_utc
               ) VALUES(?,?,?,?,?,?,?,?)
               ON CONFLICT(source_generation,identity_digest,lifecycle_state)
               DO UPDATE SET
                   missing_trigger_ids_json=excluded.missing_trigger_ids_json,
                   final_frozen=MAX(final_frozen,excluded.final_frozen),
                   last_observed_at_utc=excluded.last_observed_at_utc""",
            (
                source_generation, identity_digest, lifecycle_state,
                durable_trigger_count, missing, int(final_frozen), observed, observed,
            ),
        )

    def validate_frontier_readiness(
        self, *, source_generation: int, trigger_ids: tuple[str, ...],
        durable_trigger_count: int, identity_digest: str,
        max_evaluated_at_utc: str | None, max_durable_order: int | None,
        max_trigger_kind: str | None, max_trigger_id: str | None,
        producer_closed_at_utc: str,
        source_triggers: Mapping[str, ShadowDecisionTriggerV1],
        observed_at_utc: str, final_frozen: bool = False,
        should_yield: Callable[[], bool] | None = None,
    ) -> ShadowDecisionFrontierReadinessV1 | None:
        """Validate an observed source frontier without closing it prematurely."""
        if type(source_generation) is not int or source_generation < 1:
            raise ShadowDecisionRuntimeStateErrorV1("invalid publication frontier generation")
        identities = tuple(sorted(trigger_ids))
        if len(set(identities)) != len(identities):
            raise ShadowDecisionRuntimeStateErrorV1(
                "publication frontier contains duplicate trigger identities"
            )
        if durable_trigger_count != len(identities):
            raise ShadowDecisionRuntimeStateErrorV1(
                "publication frontier member count mismatch"
            )
        if canonical_digest({"identities": identities}) != identity_digest:
            raise ShadowDecisionRuntimeStateErrorV1(
                "publication frontier identity digest mismatch"
            )
        observed = canonical_utc(observed_at_utc)
        for state in ("PUBLISHED", "OBSERVED"):
            self._record_frontier_lifecycle(
                source_generation=source_generation, identity_digest=identity_digest,
                lifecycle_state=state, durable_trigger_count=durable_trigger_count,
                missing_trigger_ids=(), final_frozen=final_frozen,
                observed_at_utc=observed,
            )

        source_missing = tuple(sorted(set(identities).difference(source_triggers)))
        source_rows = [source_triggers[trigger_id] for trigger_id in identities
                       if trigger_id in source_triggers]
        source_rows.sort(key=lambda trigger: (
            trigger.evaluated_at_utc, trigger.durable_order,
            trigger.trigger_kind.value, trigger.trigger_id,
        ))
        maximum = None if not source_rows else (
            source_rows[-1].evaluated_at_utc, source_rows[-1].durable_order,
            source_rows[-1].trigger_kind.value, source_rows[-1].trigger_id,
        )
        expected_maximum = None if max_trigger_id is None else (
            canonical_utc(str(max_evaluated_at_utc)), int(max_durable_order),
            str(max_trigger_kind), str(max_trigger_id),
        )
        if not source_missing and maximum != expected_maximum:
            raise ShadowDecisionRuntimeStateErrorV1(
                "publication frontier maximum chronology key mismatch"
            )

        local_rows: dict[str, sqlite3.Row] = {}
        # The frontier is global and grows for the whole run: never bind more
        # than a bounded number of identities per statement.
        for chunk in bounded_chunks_v1(identities):
            if should_yield is not None and should_yield():
                return None
            for row in self._connection.execute(
                f"""SELECT trigger_id,trigger_json,evaluated_at_utc,durable_order,
                            trigger_kind
                     FROM shadow_decision_trigger_v1
                     WHERE trigger_id IN ({placeholders_v1(len(chunk))})""",
                chunk,
            ):
                local_rows[str(row["trigger_id"])] = row
        local_missing = tuple(sorted(set(identities).difference(local_rows)))
        for index, trigger_id in enumerate(set(identities).intersection(source_triggers, local_rows)):
            if should_yield is not None and index % 128 == 0 and should_yield():
                return None
            if local_rows[trigger_id]["trigger_json"] != self._trigger_json(
                source_triggers[trigger_id]
            ):
                raise ShadowDecisionRuntimeStateErrorV1(
                    f"publication frontier trigger payload mismatch: {trigger_id}"
                )

        existing = self._connection.execute(
            "SELECT * FROM shadow_decision_publication_frontier_v1 WHERE singleton=1"
        ).fetchone()
        if existing is not None:
            prior_generation = int(existing["generation"])
            if source_generation < prior_generation:
                raise ShadowDecisionRuntimeStateErrorV1(
                    "publication frontier generation regressed"
                )
            if (
                source_generation == prior_generation
                and existing["identity_digest"] != identity_digest
            ):
                raise ShadowDecisionRuntimeStateErrorV1(
                    "publication frontier generation identity changed"
                )
            prior_ids = {
                str(row[0]) for row in self._connection.execute(
                    "SELECT trigger_id FROM shadow_decision_publication_closed_trigger_v1"
                )
            }
            if not prior_ids.issubset(identities):
                raise ShadowDecisionRuntimeStateErrorV1(
                    "publication frontier cannot remove a closed trigger"
                )
            prior_max = None if existing["max_trigger_id"] is None else (
                existing["max_evaluated_at_utc"], int(existing["max_durable_order"]),
                existing["max_trigger_kind"], existing["max_trigger_id"],
            )
            if prior_max is not None:
                additions = [
                    (
                        trigger.evaluated_at_utc, trigger.durable_order,
                        trigger.trigger_kind.value, trigger.trigger_id,
                    )
                    for trigger in source_rows if trigger.trigger_id not in prior_ids
                ]
                if any(key <= prior_max for key in additions):
                    raise ShadowDecisionRuntimeStateErrorV1(
                        "publication frontier would admit chronology behind a closed prefix"
                    )

        missing = tuple(sorted(set(source_missing) | set(local_missing)))
        if should_yield is not None and should_yield():
            return None
        if missing:
            self._record_frontier_lifecycle(
                source_generation=source_generation, identity_digest=identity_digest,
                lifecycle_state="WAITING_FOR_FRONTIER_MEMBERS",
                durable_trigger_count=durable_trigger_count,
                missing_trigger_ids=missing, final_frozen=final_frozen,
                observed_at_utc=observed,
            )
            if final_frozen:
                raise ShadowDecisionRuntimeStateErrorV1(
                    "final frozen publication frontier missing trigger identities: "
                    + ",".join(missing)
                )
        else:
            for state in ("MATERIALIZED", "READY"):
                self._record_frontier_lifecycle(
                    source_generation=source_generation,
                    identity_digest=identity_digest, lifecycle_state=state,
                    durable_trigger_count=durable_trigger_count,
                    missing_trigger_ids=(), final_frozen=final_frozen,
                    observed_at_utc=observed,
                )
        return ShadowDecisionFrontierReadinessV1(
            source_generation=source_generation, trigger_ids=identities,
            identity_digest=identity_digest,
            durable_trigger_count=durable_trigger_count, maximum=expected_maximum,
            producer_closed_at_utc=canonical_utc(producer_closed_at_utc),
            missing_trigger_ids=missing, final_frozen=final_frozen,
        )

    def close_ready_publication_frontier(
        self, readiness: ShadowDecisionFrontierReadinessV1, *,
        observed_at_utc: str,
        should_yield: Callable[[], bool] | None = None,
    ) -> dict[str, Any] | None:
        """Close only a frontier that has already reached READY."""
        if not isinstance(readiness, ShadowDecisionFrontierReadinessV1) or not readiness.ready:
            raise ShadowDecisionRuntimeStateErrorV1(
                "publication frontier must be READY before close"
            )
        durable_ready = self._connection.execute(
            """SELECT durable_trigger_count,missing_trigger_ids_json
               FROM shadow_decision_frontier_lifecycle_v1
               WHERE source_generation=? AND identity_digest=?
                 AND lifecycle_state='READY'""",
            (readiness.source_generation, readiness.identity_digest),
        ).fetchone()
        if (
            durable_ready is None
            or int(durable_ready["durable_trigger_count"])
                != readiness.durable_trigger_count
            or tuple(json.loads(durable_ready["missing_trigger_ids_json"]))
        ):
            raise ShadowDecisionRuntimeStateErrorV1(
                "publication frontier lacks durable READY evidence"
            )
        identities = readiness.trigger_ids
        identity_digest = readiness.identity_digest
        maximum = readiness.maximum
        closed_at = readiness.producer_closed_at_utc
        fetched: list[sqlite3.Row] = []
        for chunk in bounded_chunks_v1(identities):
            if should_yield is not None and should_yield():
                return None
            fetched.extend(self._connection.execute(
                f"""SELECT trigger_id,evaluated_at_utc,durable_order,trigger_kind
                      FROM shadow_decision_trigger_v1
                      WHERE trigger_id IN ({placeholders_v1(len(chunk))})""",
                chunk,
            ))
        # Same total order the single ORDER BY statement produced.
        fetched.sort(key=lambda row: (
            row["evaluated_at_utc"], row["durable_order"],
            row["trigger_kind"], row["trigger_id"],
        ))
        rows: tuple[sqlite3.Row, ...] = tuple(fetched)
        if len(rows) != len(identities):
            raise ShadowDecisionRuntimeStateErrorV1(
                "READY publication frontier lost a materialized trigger"
            )
        self._connection.execute("BEGIN IMMEDIATE")
        try:
            existing = self._connection.execute(
                "SELECT * FROM shadow_decision_publication_frontier_v1 WHERE singleton=1"
            ).fetchone()
            if existing is not None and closed_at < existing["producer_closed_at_utc"]:
                raise ShadowDecisionRuntimeStateErrorV1(
                    "publication frontier closure timestamp regressed"
                )
            prior_ids = {
                row[0] for row in self._connection.execute(
                    "SELECT trigger_id FROM shadow_decision_publication_closed_trigger_v1"
                )
            }
            new_ids = set(identities)
            if not prior_ids.issubset(new_ids):
                raise ShadowDecisionRuntimeStateErrorV1(
                    "publication frontier cannot remove a closed trigger"
                )
            prior_max = None if existing is None or existing["max_trigger_id"] is None else (
                existing["max_evaluated_at_utc"], int(existing["max_durable_order"]),
                existing["max_trigger_kind"], existing["max_trigger_id"],
            )
            additions = [
                (row["evaluated_at_utc"], int(row["durable_order"]),
                 row["trigger_kind"], row["trigger_id"])
                for row in rows if row["trigger_id"] not in prior_ids
            ]
            if prior_max is not None and any(key <= prior_max for key in additions):
                raise ShadowDecisionRuntimeStateErrorV1(
                    "publication frontier would admit chronology behind a closed prefix"
                )
            generation = readiness.source_generation
            validity_enabled = self.runtime_policy.verified_dispositions_enabled
            additions_in_order = (
                [key[-1] for key in additions] if validity_enabled else sorted(new_ids - prior_ids)
            )
            for position, trigger_id in enumerate(additions_in_order, start=len(prior_ids) + 1):
                if should_yield is not None and should_yield():
                    self._connection.rollback()
                    return None
                self._connection.execute(
                    """INSERT INTO shadow_decision_publication_closed_trigger_v1(
                           trigger_id,generation) VALUES(?,?)""",
                    (trigger_id, generation),
                )
                if validity_enabled:
                    self._set_closed_signal_position(trigger_id, position)
            if should_yield is not None and should_yield():
                self._connection.rollback()
                return None
            self._connection.execute(
                """INSERT INTO shadow_decision_publication_frontier_v1(
                       singleton,generation,durable_trigger_count,max_evaluated_at_utc,
                       max_durable_order,max_trigger_kind,max_trigger_id,
                       identity_digest,producer_closed_at_utc
                   ) VALUES(1,?,?,?,?,?,?,?,?)
                   ON CONFLICT(singleton) DO UPDATE SET
                       generation=excluded.generation,
                       durable_trigger_count=excluded.durable_trigger_count,
                       max_evaluated_at_utc=excluded.max_evaluated_at_utc,
                       max_durable_order=excluded.max_durable_order,
                       max_trigger_kind=excluded.max_trigger_kind,
                       max_trigger_id=excluded.max_trigger_id,
                       identity_digest=excluded.identity_digest,
                       producer_closed_at_utc=excluded.producer_closed_at_utc""",
                (
                    generation, len(identities),
                    None if maximum is None else maximum[0],
                    None if maximum is None else maximum[1],
                    None if maximum is None else maximum[2],
                    None if maximum is None else maximum[3], identity_digest, closed_at,
                ),
            )
            self._connection.execute("COMMIT")
        except BaseException:
            if self._connection.in_transaction:
                self._connection.execute("ROLLBACK")
            raise
        self._record_frontier_lifecycle(
            source_generation=readiness.source_generation,
            identity_digest=readiness.identity_digest, lifecycle_state="CLOSED",
            durable_trigger_count=readiness.durable_trigger_count,
            missing_trigger_ids=(), final_frozen=readiness.final_frozen,
            observed_at_utc=observed_at_utc,
        )
        return self.publication_frontier()

    def _set_closed_signal_position(self, trigger_id: str, position: int) -> None:
        changed = self._connection.execute(
            """UPDATE shadow_decision_runtime_item_v1 SET closed_position=?
               WHERE trigger_id=? AND closed_position IS NULL""",
            (position, trigger_id),
        ).rowcount
        if changed != 1:
            raise ShadowDecisionRuntimeStateErrorV1("closed signal work is missing or duplicated")

    def close_publication_frontier(
        self, *, trigger_ids: tuple[str, ...], identity_digest: str,
        producer_closed_at_utc: str,
    ) -> dict[str, Any]:
        """Compatibility close for already-local frontiers and offline replay."""
        source = {trigger.trigger_id: trigger for trigger in self.all_triggers()}
        identities = tuple(sorted(trigger_ids))
        members = [source[trigger_id] for trigger_id in identities if trigger_id in source]
        members.sort(key=lambda trigger: (
            trigger.evaluated_at_utc, trigger.durable_order,
            trigger.trigger_kind.value, trigger.trigger_id,
        ))
        maximum = None if not members else members[-1]
        existing = self.publication_frontier()
        source_generation = 1 if existing is None else int(existing["generation"]) + int(
            set(identities) != set(existing["trigger_ids"])
        )
        readiness = self.validate_frontier_readiness(
            source_generation=source_generation, trigger_ids=identities,
            durable_trigger_count=len(identities), identity_digest=identity_digest,
            max_evaluated_at_utc=(
                None if maximum is None else maximum.evaluated_at_utc
            ),
            max_durable_order=None if maximum is None else maximum.durable_order,
            max_trigger_kind=(
                None if maximum is None else maximum.trigger_kind.value
            ),
            max_trigger_id=None if maximum is None else maximum.trigger_id,
            producer_closed_at_utc=producer_closed_at_utc,
            source_triggers=source, observed_at_utc=producer_closed_at_utc,
        )
        if not readiness.ready:
            raise ShadowDecisionRuntimeStateErrorV1(
                "publication frontier references an unknown trigger"
            )
        return self.close_ready_publication_frontier(
            readiness, observed_at_utc=producer_closed_at_utc,
        )

    def frontier_lifecycle(self) -> tuple[dict[str, Any], ...]:
        return tuple({
            **dict(row),
            "missing_trigger_ids": tuple(json.loads(row["missing_trigger_ids_json"])),
            "final_frozen": bool(row["final_frozen"]),
        } for row in self._connection.execute(
            """SELECT * FROM shadow_decision_frontier_lifecycle_v1
               ORDER BY source_generation,
                 CASE lifecycle_state
                   WHEN 'PUBLISHED' THEN 1 WHEN 'OBSERVED' THEN 2
                   WHEN 'WAITING_FOR_FRONTIER_MEMBERS' THEN 3
                   WHEN 'MATERIALIZED' THEN 4 WHEN 'READY' THEN 5
                   WHEN 'CLOSED' THEN 6 WHEN 'FINAL_FROZEN' THEN 7
                   ELSE 99
                 END,
                 first_observed_at_utc"""
        ))

    def mark_frontier_final_frozen(
        self, *, source_generation: int, identity_digest: str,
        durable_trigger_count: int, missing_trigger_ids: tuple[str, ...],
        observed_at_utc: str,
    ) -> None:
        """Persist the final/frozen marker and its exact unresolved members."""
        self._record_frontier_lifecycle(
            source_generation=source_generation, identity_digest=identity_digest,
            lifecycle_state="FINAL_FROZEN",
            durable_trigger_count=durable_trigger_count,
            missing_trigger_ids=missing_trigger_ids, final_frozen=True,
            observed_at_utc=observed_at_utc,
        )

    def publication_frontier(self) -> dict[str, Any] | None:
        row = self._connection.execute(
            "SELECT * FROM shadow_decision_publication_frontier_v1 WHERE singleton=1"
        ).fetchone()
        if row is None:
            return None
        return {
            **dict(row),
            "trigger_ids": tuple(row[0] for row in self._connection.execute(
                """SELECT trigger_id
                   FROM shadow_decision_publication_closed_trigger_v1
                   ORDER BY trigger_id"""
            )),
        }

    def publication_prefix(self) -> tuple[ShadowDecisionRuntimeItemV1, ...]:
        """Return the currently publishable canonical prefix, stopping at a gap."""
        rows = self._unresolved_closed_signal_rows(limit) if self.runtime_policy.verified_dispositions_enabled else self._connection.execute(
            """SELECT i.* FROM shadow_decision_publication_closed_trigger_v1 c
               JOIN shadow_decision_runtime_item_v1 i USING(trigger_id)
               JOIN shadow_decision_trigger_v1 t USING(trigger_id)
               WHERE i.state NOT IN ('LEDGER_COMMITTED','EXPIRED','NOT_ADMITTED_LOAD')
               ORDER BY t.evaluated_at_utc,t.durable_order,t.trigger_kind,t.trigger_id"""
        ).fetchall()
        result: list[ShadowDecisionRuntimeItemV1] = []
        for row in rows:
            if row["state"] not in {"RISK_EVALUATED", "LEDGER_PENDING"}:
                break
            result.append(self._item(row))
        return tuple(result)

    def committed_entries_for_triggers(
        self, trigger_ids: tuple[str, ...],
    ) -> tuple[str, ...]:
        if not trigger_ids:
            return ()
        entries: set[str] = set()
        for chunk in bounded_chunks_v1(tuple(trigger_ids)):
            for row in self._connection.execute(
                f"""SELECT trigger_id,ledger_entry_id
                    FROM shadow_decision_runtime_item_v1
                    WHERE trigger_id IN ({placeholders_v1(len(chunk))})
                      AND state='LEDGER_COMMITTED' AND ledger_entry_id IS NOT NULL""",
                chunk,
            ):
                entries.add(row["ledger_entry_id"])
        return tuple(sorted(entries))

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
                self.path, db_schema_version=SHADOW_DECISION_RUNTIME_SCHEMA_V1,
            )

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()


__all__ = [
    "ShadowDecisionFrontierReadinessV1", "ShadowDecisionRuntimeStateErrorV1",
    "ShadowDecisionRuntimeStateStoreV1",
]
