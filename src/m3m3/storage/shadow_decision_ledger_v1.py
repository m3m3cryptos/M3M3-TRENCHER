"""Atomic SQLite store for the global V6.7.4 shadow decision ledger."""
from __future__ import annotations

from collections import defaultdict
import json
from pathlib import Path
import sqlite3
import threading
import time

from m3m3.decision.shadow_decision_ledger_contract_v1 import (
    GENESIS_HASH_V1, SHADOW_DECISION_LEDGER_SCHEMA_V1,
    ShadowDecisionLedgerContentV1, ShadowDecisionLedgerContradictionCodeV1,
    ShadowDecisionLedgerContradictionV1, ShadowDecisionLedgerEntryV1,
    ShadowDecisionLedgerVerificationCodeV1,
    ShadowDecisionLedgerVerificationStatusV1, ShadowDecisionLedgerVerificationV1,
    ShadowDecisionReplayStatusV1,
)
from m3m3.decision.signal_contract_v1 import canonical_utc


class ShadowDecisionLedgerCrashInjectionV1(RuntimeError):
    """Test-only interruption raised inside the append transaction."""


class ShadowDecisionLedgerCorruptionV1(RuntimeError):
    def __init__(self, verification: ShadowDecisionLedgerVerificationV1):
        self.verification = verification
        super().__init__(":".join(code.value for code in verification.codes))


SCHEMA_SQL = f"""
CREATE TABLE IF NOT EXISTS shadow_decision_ledger_v1 (
    sequence INTEGER PRIMARY KEY,
    ledger_entry_id TEXT NOT NULL UNIQUE,
    chain TEXT NOT NULL,
    network TEXT NOT NULL,
    token_address TEXT NOT NULL,
    evaluation_id TEXT NOT NULL,
    evaluated_at_utc TEXT NOT NULL,
    analytical_decision TEXT NOT NULL,
    risk_decision TEXT NOT NULL,
    content_json TEXT NOT NULL,
    created_at_utc TEXT NOT NULL,
    previous_entry_hash TEXT NOT NULL,
    entry_hash TEXT NOT NULL UNIQUE,
    schema_version TEXT NOT NULL CHECK(schema_version='{SHADOW_DECISION_LEDGER_SCHEMA_V1}'),
    shadow_only INTEGER NOT NULL CHECK(shadow_only=1)
);
CREATE INDEX IF NOT EXISTS sdl_token_time
    ON shadow_decision_ledger_v1(chain,network,token_address,evaluated_at_utc,sequence);
CREATE INDEX IF NOT EXISTS sdl_evaluation
    ON shadow_decision_ledger_v1(evaluation_id,sequence);
CREATE INDEX IF NOT EXISTS sdl_analytical_decision
    ON shadow_decision_ledger_v1(analytical_decision,sequence);
CREATE INDEX IF NOT EXISTS sdl_risk_decision
    ON shadow_decision_ledger_v1(risk_decision,sequence);
CREATE INDEX IF NOT EXISTS sdl_created_at
    ON shadow_decision_ledger_v1(created_at_utc);
CREATE TABLE IF NOT EXISTS shadow_decision_ledger_verified_v1 (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    head_sequence INTEGER NOT NULL,
    head_entry_id TEXT,
    head_entry_hash TEXT NOT NULL,
    verified_at_utc TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS shadow_decision_ledger_head_v1 (
    chain_scope TEXT PRIMARY KEY CHECK(chain_scope='GLOBAL_APPEND_ORDER_V1'),
    head_sequence INTEGER NOT NULL,
    head_entry_id TEXT,
    head_entry_hash TEXT NOT NULL,
    updated_at_utc TEXT NOT NULL,
    schema_version TEXT NOT NULL
);
CREATE TRIGGER IF NOT EXISTS sdl_no_update
    BEFORE UPDATE ON shadow_decision_ledger_v1 BEGIN
    SELECT RAISE(ABORT, 'shadow decision ledger is append-only'); END;
CREATE TRIGGER IF NOT EXISTS sdl_no_delete
    BEFORE DELETE ON shadow_decision_ledger_v1 BEGIN
    SELECT RAISE(ABORT, 'shadow decision ledger is append-only'); END;
CREATE TRIGGER IF NOT EXISTS sdl_head_no_delete
    BEFORE DELETE ON shadow_decision_ledger_head_v1 BEGIN
    SELECT RAISE(ABORT, 'shadow decision ledger head cannot be deleted'); END;
"""


def _content_json(content: ShadowDecisionLedgerContentV1) -> str:
    return json.dumps(content.to_dict(), sort_keys=True, separators=(",", ":"),
                      ensure_ascii=True, allow_nan=False)


class _ShadowDecisionLedgerQueriesV1:
    _connection: sqlite3.Connection

    @staticmethod
    def _entry(row: sqlite3.Row) -> ShadowDecisionLedgerEntryV1:
        content = ShadowDecisionLedgerContentV1.from_dict(json.loads(row["content_json"]))
        return ShadowDecisionLedgerEntryV1(
            content, int(row["sequence"]), row["created_at_utc"],
            row["previous_entry_hash"], row["entry_hash"],
        )

    def get_by_entry_id(self, ledger_entry_id: str) -> ShadowDecisionLedgerEntryV1 | None:
        row = self._connection.execute(
            "SELECT * FROM shadow_decision_ledger_v1 WHERE ledger_entry_id=?",
            (ledger_entry_id,),
        ).fetchone()
        return None if row is None else self._entry(row)

    def _list(self, sql: str, parameters: tuple) -> tuple[ShadowDecisionLedgerEntryV1, ...]:
        return tuple(self._entry(row) for row in self._connection.execute(sql, parameters))

    def list_by_token(
        self, *, chain: str, network: str, token_address: str,
    ) -> tuple[ShadowDecisionLedgerEntryV1, ...]:
        return self._list(
            """SELECT * FROM shadow_decision_ledger_v1
               WHERE chain=? AND network=? AND token_address=? ORDER BY sequence""",
            (chain.lower(), network.lower(), token_address),
        )

    def list_by_evaluation_id(self, evaluation_id: str) -> tuple[ShadowDecisionLedgerEntryV1, ...]:
        return self._list(
            "SELECT * FROM shadow_decision_ledger_v1 WHERE evaluation_id=? ORDER BY sequence",
            (evaluation_id,),
        )

    def latest_for_token_at_or_before(
        self, *, chain: str, network: str, token_address: str, evaluated_at_utc: str,
        exclude_evaluation_id: str | None = None,
    ) -> ShadowDecisionLedgerEntryV1 | None:
        sql = """SELECT * FROM shadow_decision_ledger_v1
                 WHERE chain=? AND network=? AND token_address=? AND evaluated_at_utc<=?"""
        parameters: tuple[str, ...] = (
            chain.lower(), network.lower(), token_address,
            canonical_utc(evaluated_at_utc),
        )
        if exclude_evaluation_id is not None:
            sql += " AND evaluation_id<>?"
            parameters += (exclude_evaluation_id,)
        sql += " ORDER BY evaluated_at_utc DESC,sequence DESC LIMIT 1"
        row = self._connection.execute(sql, parameters).fetchone()
        return None if row is None else self._entry(row)

    def list_by_decision(self, decision: str) -> tuple[ShadowDecisionLedgerEntryV1, ...]:
        return self._list(
            "SELECT * FROM shadow_decision_ledger_v1 WHERE analytical_decision=? ORDER BY sequence",
            (decision,),
        )

    def list_by_risk_decision(self, decision: str) -> tuple[ShadowDecisionLedgerEntryV1, ...]:
        return self._list(
            "SELECT * FROM shadow_decision_ledger_v1 WHERE risk_decision=? ORDER BY sequence",
            (decision,),
        )

    def entries(self) -> tuple[ShadowDecisionLedgerEntryV1, ...]:
        return self._list("SELECT * FROM shadow_decision_ledger_v1 ORDER BY sequence", ())

    def entries_page_after(
        self, after_sequence: int, limit: int,
    ) -> tuple[ShadowDecisionLedgerEntryV1, ...]:
        """At most ``limit`` entries with ``sequence > after_sequence``, ascending.

        Bounded counterpart of ``entries()``: only the returned rows are read
        and decoded, using the INTEGER PRIMARY KEY ``sequence``.
        """
        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 0:
            raise ValueError("limit must be a non-negative integer")
        if isinstance(after_sequence, bool) or not isinstance(after_sequence, int):
            raise ValueError("after_sequence must be an integer")
        if limit == 0:
            return ()
        return self._list(
            "SELECT * FROM shadow_decision_ledger_v1 WHERE sequence>? "
            "ORDER BY sequence LIMIT ?",
            (after_sequence, limit),
        )

    @property
    def entries_total(self) -> int:
        return int(self._connection.execute(
            "SELECT COUNT(*) FROM shadow_decision_ledger_v1"
        ).fetchone()[0])

    def head_position(self) -> tuple[int, str]:
        row = self._connection.execute(
            """SELECT head_sequence,head_entry_hash FROM shadow_decision_ledger_head_v1
               WHERE chain_scope='GLOBAL_APPEND_ORDER_V1'"""
        ).fetchone()
        if row is None or row[0] < 0 or not row[1]:
            raise ValueError("shadow decision ledger head is missing or invalid")
        return row[0], row[1]

    def verify(self, *, check_budget=None) -> ShadowDecisionLedgerVerificationV1:
        return self._verify_from(0, GENESIS_HASH_V1, None, check_budget=check_budget)

    def _verify_from(
        self, after_sequence: int, anchor_hash: str, anchor_id: str | None,
        codes: set[ShadowDecisionLedgerVerificationCodeV1] | None = None, *, check_budget=None,
    ) -> ShadowDecisionLedgerVerificationV1:
        """Verify every row after an already verified anchor (genesis for a full pass).

        Rows before the anchor are trusted: the ledger is append-only (update
        and delete are rejected by triggers) and ids/hashes are UNIQUE.
        """
        started = time.perf_counter_ns()
        codes = set() if codes is None else codes
        rows = self._connection.execute(
            "SELECT * FROM shadow_decision_ledger_v1 WHERE sequence>? ORDER BY sequence",
            (after_sequence,),
        )
        head = self._connection.execute(
            "SELECT * FROM shadow_decision_ledger_head_v1 WHERE chain_scope='GLOBAL_APPEND_ORDER_V1'"
        ).fetchone()
        previous = anchor_hash
        ids: set[str] = set()
        hashes: set[str] = set()
        verified = after_sequence
        last_id, last_hash, row_count = anchor_id, anchor_hash, 0
        for expected_sequence, row in enumerate(rows, after_sequence + 1):
            if check_budget is not None:
                check_budget()
            last_id, last_hash = row["ledger_entry_id"], row["entry_hash"]
            row_count += 1
            if int(row["sequence"]) != expected_sequence:
                codes.add(ShadowDecisionLedgerVerificationCodeV1.SEQUENCE_GAP)
            if row["ledger_entry_id"] in ids:
                codes.add(ShadowDecisionLedgerVerificationCodeV1.DUPLICATE_ID)
            if row["entry_hash"] in hashes:
                codes.add(ShadowDecisionLedgerVerificationCodeV1.DUPLICATE_HASH)
            ids.add(row["ledger_entry_id"])
            hashes.add(row["entry_hash"])
            if row["schema_version"] != SHADOW_DECISION_LEDGER_SCHEMA_V1:
                codes.add(ShadowDecisionLedgerVerificationCodeV1.SCHEMA_INVALID)
            if row["previous_entry_hash"] != previous:
                codes.add(ShadowDecisionLedgerVerificationCodeV1.PREVIOUS_HASH_MISMATCH)
            try:
                entry = self._entry(row)
            except (KeyError, TypeError, ValueError, json.JSONDecodeError):
                codes.add(ShadowDecisionLedgerVerificationCodeV1.ENTRY_HASH_MISMATCH)
                continue
            if (
                entry.ledger_entry_id != row["ledger_entry_id"]
                or entry.content.chain != row["chain"]
                or entry.content.network != row["network"]
                or entry.content.token_address != row["token_address"]
                or entry.content.evaluation_id != row["evaluation_id"]
                or entry.content.evaluated_at_utc != row["evaluated_at_utc"]
                or entry.content.analytical_decision != row["analytical_decision"]
                or entry.content.risk_decision != row["risk_decision"]
            ):
                codes.add(ShadowDecisionLedgerVerificationCodeV1.ROW_PAYLOAD_MISMATCH)
            previous = row["entry_hash"]
            verified += 1
        if head is None:
            codes.add(ShadowDecisionLedgerVerificationCodeV1.HEAD_MISSING)
            head_sequence, head_hash = -1, ""
        else:
            head_sequence, head_hash = int(head["head_sequence"]), head["head_entry_hash"]
            if (
                head_sequence != after_sequence + row_count
                or head_hash != last_hash
                or head["head_entry_id"] != last_id
                or head["schema_version"] != SHADOW_DECISION_LEDGER_SCHEMA_V1
            ):
                codes.add(ShadowDecisionLedgerVerificationCodeV1.HEAD_MISMATCH)
        if not codes:
            codes.add(ShadowDecisionLedgerVerificationCodeV1.VALID)
        latency = (time.perf_counter_ns() - started) / 1_000_000.0
        status = (
            ShadowDecisionLedgerVerificationStatusV1.VALID
            if codes == {ShadowDecisionLedgerVerificationCodeV1.VALID}
            else ShadowDecisionLedgerVerificationStatusV1.INVALID
        )
        return ShadowDecisionLedgerVerificationV1(
            status, tuple(sorted(codes, key=lambda code: code.value)), verified,
            head_sequence, head_hash, round(latency, 6),
        )


class ShadowDecisionLedgerReaderV1(_ShadowDecisionLedgerQueriesV1):
    """Read-only query and verification surface."""

    def __init__(self, path: str | Path):
        self.path = Path(path)
        self._connection = sqlite3.connect(
            f"file:{self.path.resolve().as_posix()}?mode=ro", uri=True,
        )
        self._connection.row_factory = sqlite3.Row

    def verify_from_persisted_anchor(self) -> ShadowDecisionLedgerVerificationV1:
        """Verify only rows after the runtime writer's persisted verified anchor.

        Strictly read-only: the anchor (``shadow_decision_ledger_verified_v1``)
        is read, never written or advanced.  With no usable anchor (table
        missing/unreadable, no row, or sequence 0) this is a full ``verify()``.
        Otherwise the anchor row must still exist with the same id and hash
        (else PREVIOUS_HASH_MISMATCH, invalid) and only later rows are walked.

        Accepted limitation: a row rewritten *before* the anchor is not
        detected by this pass; full ``verify()`` (finalization, drain, dataset
        builds, replay, close evidence) still covers the whole chain.
        """
        try:
            row = self._connection.execute(
                "SELECT head_sequence,head_entry_hash,head_entry_id "
                "FROM shadow_decision_ledger_verified_v1 WHERE singleton=1"
            ).fetchone()
            anchor = None if row is None else (int(row[0]), str(row[1]), row[2])
        except (sqlite3.Error, TypeError, ValueError):
            anchor = None
        if anchor is None or anchor[0] <= 0:
            return self.verify()
        sequence, entry_hash, entry_id = anchor
        codes: set[ShadowDecisionLedgerVerificationCodeV1] = set()
        stored = self._connection.execute(
            "SELECT entry_hash,ledger_entry_id FROM shadow_decision_ledger_v1 WHERE sequence=?",
            (sequence,),
        ).fetchone()
        if stored is None or stored["entry_hash"] != entry_hash or stored["ledger_entry_id"] != entry_id:
            codes.add(ShadowDecisionLedgerVerificationCodeV1.PREVIOUS_HASH_MISMATCH)
        return self._verify_from(sequence, entry_hash, entry_id, codes)

    def close(self) -> None:
        self._connection.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()


class ShadowDecisionLedgerStoreV1(_ShadowDecisionLedgerQueriesV1):
    """One global chain serialized with ``BEGIN IMMEDIATE``."""

    def __init__(
        self, path: str | Path, *, verify_on_open: bool = True,
        synchronous: str = "FULL", journal_mode: str = "WAL",
    ):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._connection = sqlite3.connect(self.path, timeout=30.0, isolation_level=None)
        self._connection.row_factory = sqlite3.Row
        self._connection.execute("PRAGMA busy_timeout=30000")
        if journal_mode not in {"WAL", "MEMORY"}:
            raise ValueError("SQLite journal_mode must be WAL or MEMORY")
        self._connection.execute(f"PRAGMA journal_mode={journal_mode}")
        if synchronous not in {"FULL", "NORMAL", "OFF"}:
            raise ValueError("SQLite synchronous must be FULL, NORMAL or OFF")
        self._connection.execute(f"PRAGMA synchronous={synchronous}")
        self._connection.executescript(SCHEMA_SQL)
        self._connection.execute(
            """INSERT OR IGNORE INTO shadow_decision_ledger_head_v1(
                   chain_scope,head_sequence,head_entry_id,head_entry_hash,
                   updated_at_utc,schema_version
               ) VALUES('GLOBAL_APPEND_ORDER_V1',0,NULL,?,?,?)""",
            (GENESIS_HASH_V1, "1970-01-01T00:00:00Z", SHADOW_DECISION_LEDGER_SCHEMA_V1),
        )
        self._contradictions = 0
        self._append_ms: list[float] = []
        self._replay_counts: defaultdict[str, int] = defaultdict(int)
        self._mutex = threading.RLock()
        if verify_on_open:
            verification = self.verify()
            if verification.status is ShadowDecisionLedgerVerificationStatusV1.INVALID:
                self.close()
                raise ShadowDecisionLedgerCorruptionV1(verification)

    @property
    def _verified_anchor(self) -> tuple[int, str, str | None] | None:
        """(sequence, entry_hash, entry_id) of the last prefix verified VALID."""
        row = self._connection.execute(
            "SELECT head_sequence,head_entry_hash,head_entry_id FROM shadow_decision_ledger_verified_v1 WHERE singleton=1"
        ).fetchone()
        return None if row is None else (int(row[0]), row[1], row[2])

    def _record_verified(self, result: ShadowDecisionLedgerVerificationV1) -> None:
        if result.status is not ShadowDecisionLedgerVerificationStatusV1.VALID:
            self._connection.execute("DELETE FROM shadow_decision_ledger_verified_v1")
            return
        head = self._connection.execute(
            "SELECT head_entry_id FROM shadow_decision_ledger_head_v1 WHERE chain_scope='GLOBAL_APPEND_ORDER_V1'"
        ).fetchone()
        self._connection.execute(
            """INSERT OR REPLACE INTO shadow_decision_ledger_verified_v1(
                   singleton,head_sequence,head_entry_id,head_entry_hash,verified_at_utc
               ) VALUES(1,?,?,?,strftime('%Y-%m-%dT%H:%M:%SZ','now'))""",
            (result.head_sequence, head[0], result.head_entry_hash),
        )

    def verify_appended(self) -> ShadowDecisionLedgerVerificationV1:
        """Verify only rows appended since the last VALID pass, persisted across opens.

        Runtimes reopen the ledger every cycle, and a full pass re-hashed every
        entry each time (8 s at ~9k entries, linear in run length).  The anchor
        row is re-checked so a rewritten prefix still fails closed; with no
        anchor this is a full pass.  Finalization and replay keep full passes.
        """
        anchor = self._verified_anchor
        if anchor is None:
            result = self.verify()
            self._record_verified(result)
            return result
        sequence, entry_hash, entry_id = anchor
        codes: set[ShadowDecisionLedgerVerificationCodeV1] = set()
        if sequence:
            row = self._connection.execute(
                "SELECT entry_hash,ledger_entry_id FROM shadow_decision_ledger_v1 WHERE sequence=?",
                (sequence,),
            ).fetchone()
            if row is None or row["entry_hash"] != entry_hash or row["ledger_entry_id"] != entry_id:
                codes.add(ShadowDecisionLedgerVerificationCodeV1.PREVIOUS_HASH_MISMATCH)
        result = self._verify_from(sequence, entry_hash, entry_id, codes)
        # Only write when the anchor moves or is invalidated, so verifying an
        # unchanged ledger never modifies the file.
        if result.status is not ShadowDecisionLedgerVerificationStatusV1.VALID or result.head_sequence != sequence:
            self._record_verified(result)
        return result

    def entries_after(self, sequence: int, *, limit: int | None = None) -> tuple[ShadowDecisionLedgerEntryV1, ...]:
        return self._list(
            "SELECT * FROM shadow_decision_ledger_v1 WHERE sequence>? ORDER BY sequence LIMIT ?",
            (sequence, -1 if limit is None else limit),
        )

    def duplicated_evaluation_id(self) -> str | None:
        row = self._connection.execute(
            """SELECT evaluation_id FROM shadow_decision_ledger_v1
               GROUP BY evaluation_id HAVING COUNT(*)>1 LIMIT 1"""
        ).fetchone()
        return None if row is None else row[0]

    def append(
        self, content: ShadowDecisionLedgerContentV1, *, created_at_utc: str,
        _failpoint: str | None = None,
    ) -> ShadowDecisionLedgerEntryV1:
        if not isinstance(content, ShadowDecisionLedgerContentV1):
            raise TypeError("validated ShadowDecisionLedgerContentV1 required")
        created = canonical_utc(created_at_utc)
        started = time.perf_counter_ns()
        with self._mutex:
            self._connection.execute("BEGIN IMMEDIATE")
            try:
                existing = self._connection.execute(
                    "SELECT * FROM shadow_decision_ledger_v1 WHERE ledger_entry_id=?",
                    (content.ledger_entry_id,),
                ).fetchone()
                if existing is not None:
                    if existing["content_json"] != _content_json(content):
                        self._contradictions += 1
                        raise ShadowDecisionLedgerContradictionV1(
                            ShadowDecisionLedgerContradictionCodeV1.LOGICAL_IDENTITY_PAYLOAD_MISMATCH,
                            content.ledger_entry_id,
                        )
                    self._connection.execute("COMMIT")
                    result = self._entry(existing)
                    self._append_ms.append((time.perf_counter_ns() - started) / 1_000_000.0)
                    return result
                for parent_id in content.causal_parent_ids:
                    if self._connection.execute(
                        "SELECT 1 FROM shadow_decision_ledger_v1 WHERE ledger_entry_id=?",
                        (parent_id,),
                    ).fetchone() is None:
                        self._contradictions += 1
                        raise ShadowDecisionLedgerContradictionV1(
                            ShadowDecisionLedgerContradictionCodeV1.CAUSAL_PARENT_MISSING,
                            content.ledger_entry_id,
                        )
                head = self._connection.execute(
                    "SELECT * FROM shadow_decision_ledger_head_v1 WHERE chain_scope='GLOBAL_APPEND_ORDER_V1'"
                ).fetchone()
                if head is None:
                    raise RuntimeError("shadow decision ledger head is missing")
                sequence = int(head["head_sequence"]) + 1
                entry = ShadowDecisionLedgerEntryV1.seal(
                    content, sequence=sequence, created_at_utc=created,
                    previous_entry_hash=head["head_entry_hash"],
                )
                if _failpoint == "BEFORE_INSERT":
                    raise ShadowDecisionLedgerCrashInjectionV1(_failpoint)
                self._connection.execute(
                    """INSERT INTO shadow_decision_ledger_v1(
                           sequence,ledger_entry_id,chain,network,token_address,
                           evaluation_id,evaluated_at_utc,analytical_decision,risk_decision,
                           content_json,created_at_utc,previous_entry_hash,entry_hash,
                           schema_version,shadow_only
                       ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,1)""",
                    (
                        entry.sequence, content.ledger_entry_id, content.chain, content.network,
                        content.token_address, content.evaluation_id, content.evaluated_at_utc,
                        content.analytical_decision, content.risk_decision,
                        _content_json(content), entry.created_at_utc,
                        entry.previous_entry_hash, entry.entry_hash, content.schema_version,
                    ),
                )
                if _failpoint == "AFTER_INSERT_BEFORE_HEAD":
                    raise ShadowDecisionLedgerCrashInjectionV1(_failpoint)
                self._connection.execute(
                    """UPDATE shadow_decision_ledger_head_v1 SET
                           head_sequence=?,head_entry_id=?,head_entry_hash=?,updated_at_utc=?
                       WHERE chain_scope='GLOBAL_APPEND_ORDER_V1'""",
                    (sequence, content.ledger_entry_id, entry.entry_hash, created),
                )
                if _failpoint == "AFTER_HEAD_BEFORE_COMMIT":
                    raise ShadowDecisionLedgerCrashInjectionV1(_failpoint)
                self._connection.execute("COMMIT")
                self._append_ms.append((time.perf_counter_ns() - started) / 1_000_000.0)
                return entry
            except BaseException:
                if self._connection.in_transaction:
                    self._connection.execute("ROLLBACK")
                raise

    def record_replay_status(self, status: ShadowDecisionReplayStatusV1) -> None:
        self._replay_counts[status.value] += 1

    def metrics(self) -> dict[str, int | float]:
        counts = {
            row[0]: int(row[1]) for row in self._connection.execute(
                "SELECT analytical_decision,COUNT(*) FROM shadow_decision_ledger_v1 GROUP BY analytical_decision"
            )
        }
        risk_counts = {
            row[0]: int(row[1]) for row in self._connection.execute(
                "SELECT risk_decision,COUNT(*) FROM shadow_decision_ledger_v1 GROUP BY risk_decision"
            )
        }
        verification = self.verify_appended()
        return {
            "entries_total": self.entries_total,
            "enters": counts.get("ENTER", 0), "watches": counts.get("WATCH", 0),
            "rejects": counts.get("REJECT", 0), "allows": risk_counts.get("ALLOW", 0),
            "defers": risk_counts.get("DEFER", 0), "blocks": risk_counts.get("BLOCK", 0),
            "contradictions": self._contradictions,
            "replay_matches": self._replay_counts["MATCH"],
            "replay_divergences": self._replay_counts["DIVERGED"],
            "chain_verify_ms": verification.verify_ms,
            "append_ms": 0.0 if not self._append_ms else round(
                sum(self._append_ms) / len(self._append_ms), 6,
            ),
        }

    def close(self) -> None:
        self._connection.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()


def verify_shadow_decision_ledger_v1(
    path: str | Path,
) -> ShadowDecisionLedgerVerificationV1:
    with ShadowDecisionLedgerReaderV1(path) as reader:
        return reader.verify()


__all__ = [
    "ShadowDecisionLedgerCorruptionV1", "ShadowDecisionLedgerCrashInjectionV1",
    "ShadowDecisionLedgerReaderV1", "ShadowDecisionLedgerStoreV1",
    "verify_shadow_decision_ledger_v1",
]
