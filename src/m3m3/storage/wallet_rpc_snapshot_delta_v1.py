"""Tamper-evident checkpoint/delta storage for wallet RPC work snapshots.

The store is deliberately internal to the shadow evidence archive.  Callers
continue to read and write complete logical snapshots; this module owns the
structured delta representation, chain verification and atomic head update.
"""
from __future__ import annotations

from copy import deepcopy
import hashlib
import json
import sqlite3
import time

from m3m3.events.wallet_v1 import utc_timestamp
from m3m3.ingestion.evm.wallet_v1 import canonical_json


SNAPSHOT_DELTA_SCHEMA = "m3m3-wallet-rpc-snapshot-delta/v1"
DEFAULT_CHECKPOINT_DELTA_COUNT = 64
DEFAULT_CHECKPOINT_DELTA_BYTES = 16 * 1024 * 1024
SNAPSHOT_DELTA_TABLES = frozenset({
    "shadow_evidence_work_checkpoint_v1",
    "shadow_evidence_work_delta_v1",
    "shadow_evidence_work_snapshot_head_v1",
    "shadow_evidence_work_snapshot_retention_v1",
})
WORK_SNAPSHOT_PRIMARY_KEYS = {
    "wallet_rpc_discovery_stream_v1": ("stream_id",),
    "wallet_rpc_generation_v1": ("generation_id",),
    "wallet_rpc_signature_v1": ("chain", "commitment", "signature"),
    "wallet_rpc_discovery_page_v1": ("page_id",),
    "wallet_rpc_generation_signature_v1": (
        "generation_id", "signature"),
    "wallet_rpc_obligation_v1": ("obligation_id",),
    "wallet_rpc_obligation_required_receipt_v1": (
        "obligation_id", "functional_role", "database_instance_id",
        "receipt_sequence"),
    "wallet_rpc_scheduler_state_v1": ("scheduler_key",),
}


class SnapshotChainIntegrityError(ValueError):
    """The durable snapshot chain cannot be trusted or reconstructed."""


class SnapshotCrashInjection(RuntimeError):
    """Test-only interruption raised inside the atomic snapshot transaction."""


def _encoded(value):
    return canonical_json(value).decode("utf-8")


def _digest(value):
    return hashlib.sha256(canonical_json(value)).hexdigest()


def _byte_length(value):
    return len(canonical_json(value))


def _validate_payload(payload):
    if not isinstance(payload, dict) or any(
            not isinstance(table, str) or not table or
            not isinstance(rows, list) or
            any(not isinstance(row, dict) for row in rows)
            for table, rows in payload.items()):
        raise ValueError("structured snapshot payload required")
    if any(rows != sorted(rows, key=_encoded) for rows in payload.values()):
        raise ValueError("snapshot entities require canonical order")


def _validate_primary_keys(payload, primary_keys):
    if not isinstance(primary_keys, dict) or set(primary_keys) != set(payload):
        raise ValueError("snapshot primary keys must cover every table")
    normalized = {}
    for table in sorted(payload):
        keys = tuple(primary_keys[table])
        if not keys or any(not isinstance(key, str) or not key for key in keys):
            raise ValueError("nonempty snapshot primary keys required")
        identities = []
        for row in payload[table]:
            try:
                identity = tuple(row[key] for key in keys)
            except KeyError:
                raise ValueError(
                    "snapshot row lacks its declared primary key") from None
            identities.append(_encoded(identity))
        if len(identities) != len(set(identities)):
            raise ValueError("snapshot primary key is not unique")
        normalized[table] = keys
    return normalized


def _row_map(rows, keys):
    result = {}
    for row in rows:
        identity = tuple(row[key] for key in keys)
        encoded_identity = _encoded(identity)
        if encoded_identity in result:
            raise SnapshotChainIntegrityError(
                "snapshot contains duplicate entity identity")
        result[encoded_identity] = (identity, row)
    return result


def structured_delta(previous, current, primary_keys):
    """Return a deterministic entity delta or ``None`` for an exact match."""
    _validate_payload(previous)
    _validate_payload(current)
    if set(previous) != set(current):
        raise ValueError("snapshot table set changed")
    keys_by_table = _validate_primary_keys(current, primary_keys)
    tables = {}
    for table in sorted(current):
        keys = keys_by_table[table]
        before = _row_map(previous[table], keys)
        after = _row_map(current[table], keys)
        deletes = [list(before[key][0]) for key in sorted(set(before) - set(after))]
        upserts = [after[key][1] for key in sorted(after)
                   if key not in before or before[key][1] != after[key][1]]
        if deletes or upserts:
            tables[table] = {
                "primary_key": list(keys),
                "deletes": deletes,
                "upserts": upserts,
            }
    return None if not tables else {"tables": tables}


def apply_structured_delta(state, delta):
    """Apply a validated structural delta and return a fresh logical state."""
    _validate_payload(state)
    if not isinstance(delta, dict) or set(delta) != {"tables"} or not isinstance(
            delta["tables"], dict):
        raise SnapshotChainIntegrityError("invalid structured snapshot delta")
    result = deepcopy(state)
    for table, change in sorted(delta["tables"].items()):
        if table not in result or not isinstance(change, dict) or set(change) != {
                "primary_key", "deletes", "upserts"}:
            raise SnapshotChainIntegrityError(
                "snapshot delta references an invalid table")
        keys = tuple(change["primary_key"])
        if (not keys or any(not isinstance(key, str) or not key for key in keys)
                or not isinstance(change["deletes"], list)
                or not isinstance(change["upserts"], list)):
            raise SnapshotChainIntegrityError("invalid snapshot delta payload")
        mapped = _row_map(result[table], keys)
        for identity in change["deletes"]:
            if not isinstance(identity, list) or len(identity) != len(keys):
                raise SnapshotChainIntegrityError(
                    "invalid snapshot delete identity")
            encoded_identity = _encoded(tuple(identity))
            if encoded_identity not in mapped:
                raise SnapshotChainIntegrityError(
                    "snapshot delta deletes an unknown entity")
            del mapped[encoded_identity]
        for row in change["upserts"]:
            if not isinstance(row, dict):
                raise SnapshotChainIntegrityError(
                    "snapshot delta upsert is not an entity")
            try:
                identity = tuple(row[key] for key in keys)
            except KeyError:
                raise SnapshotChainIntegrityError(
                    "snapshot delta upsert lacks its identity") from None
            mapped[_encoded(identity)] = (identity, row)
        result[table] = sorted(
            (value[1] for value in mapped.values()), key=_encoded)
    return result


class WalletRpcSnapshotDeltaStoreV1:
    """Atomic full-checkpoint plus structured-delta snapshot chain."""

    def __init__(self, connection, *, checkpoint_delta_count=
                 DEFAULT_CHECKPOINT_DELTA_COUNT,
                 checkpoint_delta_bytes=DEFAULT_CHECKPOINT_DELTA_BYTES):
        if not isinstance(connection, sqlite3.Connection):
            raise ValueError("SQLite connection required")
        if (type(checkpoint_delta_count) is not int or
                checkpoint_delta_count < 1):
            raise ValueError("positive checkpoint delta count required")
        if (type(checkpoint_delta_bytes) is not int or
                checkpoint_delta_bytes < 1):
            raise ValueError("positive checkpoint delta byte limit required")
        self._connection = connection
        self.checkpoint_delta_count = checkpoint_delta_count
        self.checkpoint_delta_bytes = checkpoint_delta_bytes
        self._cache = None
        self._cache_head_hash = None
        self._last_reconstruct_ms = 0.0
        self._last_verify_ms = 0.0
        self._create_schema()

    def _create_schema(self):
        self._connection.executescript("""
            CREATE TABLE IF NOT EXISTS shadow_evidence_work_checkpoint_v1(
                checkpoint_hash TEXT PRIMARY KEY,
                sequence INTEGER NOT NULL UNIQUE CHECK(sequence>=1),
                previous_entry_hash TEXT,
                state_digest TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                logical_bytes INTEGER NOT NULL CHECK(logical_bytes>=0),
                created_at_utc TEXT NOT NULL,
                schema_version TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS shadow_evidence_work_delta_v1(
                delta_hash TEXT PRIMARY KEY,
                sequence INTEGER NOT NULL UNIQUE CHECK(sequence>=1),
                base_checkpoint_hash TEXT NOT NULL,
                previous_delta_hash TEXT,
                previous_entry_hash TEXT NOT NULL,
                resulting_state_digest TEXT NOT NULL,
                delta_json TEXT NOT NULL,
                logical_bytes INTEGER NOT NULL CHECK(logical_bytes>=0),
                created_at_utc TEXT NOT NULL,
                schema_version TEXT NOT NULL,
                FOREIGN KEY(base_checkpoint_hash)
                    REFERENCES shadow_evidence_work_checkpoint_v1(checkpoint_hash)
            );
            CREATE TABLE IF NOT EXISTS shadow_evidence_work_snapshot_head_v1(
                head_key TEXT PRIMARY KEY CHECK(head_key='work'),
                sequence INTEGER NOT NULL CHECK(sequence>=1),
                entry_kind TEXT NOT NULL CHECK(entry_kind IN ('CHECKPOINT','DELTA')),
                entry_hash TEXT NOT NULL,
                base_checkpoint_hash TEXT NOT NULL,
                state_digest TEXT NOT NULL,
                updated_at_utc TEXT NOT NULL,
                schema_version TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS shadow_evidence_work_snapshot_retention_v1(
                entry_hash TEXT PRIMARY KEY,
                entry_kind TEXT NOT NULL CHECK(entry_kind IN ('CHECKPOINT','DELTA')),
                sequence INTEGER NOT NULL CHECK(sequence>=1),
                superseded_by_checkpoint_hash TEXT NOT NULL,
                marked_at_utc TEXT NOT NULL,
                schema_version TEXT NOT NULL
            );
        """)
        self._connection.commit()

    def _head(self):
        row = self._connection.execute("""
            SELECT sequence,entry_kind,entry_hash,base_checkpoint_hash,
                   state_digest,updated_at_utc,schema_version
              FROM shadow_evidence_work_snapshot_head_v1 WHERE head_key='work'
        """).fetchone()
        return None if row is None else dict(row)

    @staticmethod
    def _checkpoint_material(*, sequence, previous_entry_hash, state_digest,
                             payload, created_at_utc):
        return {
            "schema_version": SNAPSHOT_DELTA_SCHEMA,
            "entry_kind": "CHECKPOINT",
            "sequence": sequence,
            "previous_entry_hash": previous_entry_hash,
            "state_digest": state_digest,
            "payload": payload,
            "created_at_utc": created_at_utc,
        }

    @staticmethod
    def _delta_material(*, sequence, base_checkpoint_hash,
                        previous_delta_hash, previous_entry_hash,
                        resulting_state_digest, delta, created_at_utc):
        return {
            "schema_version": SNAPSHOT_DELTA_SCHEMA,
            "entry_kind": "DELTA",
            "sequence": sequence,
            "base_checkpoint_hash": base_checkpoint_hash,
            "previous_delta_hash": previous_delta_hash,
            "previous_entry_hash": previous_entry_hash,
            "resulting_state_digest": resulting_state_digest,
            "delta": delta,
            "created_at_utc": created_at_utc,
        }

    def _entries(self, *, through_sequence=None):
        rows = []
        for row in self._connection.execute("""
            SELECT sequence,'CHECKPOINT' AS entry_kind,
                   checkpoint_hash AS entry_hash,previous_entry_hash,
                   NULL AS base_checkpoint_hash,NULL AS previous_delta_hash,
                   state_digest,payload_json,logical_bytes,created_at_utc,
                   schema_version
              FROM shadow_evidence_work_checkpoint_v1
            UNION ALL
            SELECT sequence,'DELTA' AS entry_kind,
                   delta_hash AS entry_hash,previous_entry_hash,
                   base_checkpoint_hash,previous_delta_hash,
                   resulting_state_digest,delta_json,logical_bytes,
                   created_at_utc,schema_version
              FROM shadow_evidence_work_delta_v1
             ORDER BY sequence
        """):
            value = dict(row)
            if through_sequence is None or value["sequence"] <= through_sequence:
                rows.append(value)
        return rows

    def _verify_chain(self, head):
        started = time.perf_counter()
        if head["schema_version"] != SNAPSHOT_DELTA_SCHEMA:
            raise SnapshotChainIntegrityError(
                "unsupported snapshot head schema")
        entries = self._entries()
        if not entries:
            raise SnapshotChainIntegrityError(
                "snapshot head has no chain entries")
        expected_sequences = list(range(1, head["sequence"] + 1))
        if [item["sequence"] for item in entries] != expected_sequences:
            raise SnapshotChainIntegrityError("snapshot sequence gap")
        previous_entry_hash = None
        active_checkpoint = None
        previous_delta_hash = None
        for item in entries:
            if item["schema_version"] != SNAPSHOT_DELTA_SCHEMA:
                raise SnapshotChainIntegrityError(
                    "unsupported snapshot chain schema")
            try:
                payload = json.loads(item["payload_json"])
            except (TypeError, ValueError):
                raise SnapshotChainIntegrityError(
                    "snapshot chain payload is invalid JSON") from None
            if item["entry_kind"] == "CHECKPOINT":
                material = self._checkpoint_material(
                    sequence=item["sequence"],
                    previous_entry_hash=item["previous_entry_hash"],
                    state_digest=item["state_digest"], payload=payload,
                    created_at_utc=item["created_at_utc"])
                if item["previous_entry_hash"] != previous_entry_hash:
                    raise SnapshotChainIntegrityError(
                        "snapshot checkpoint chain mismatch")
                if _digest(payload) != item["state_digest"]:
                    raise SnapshotChainIntegrityError(
                        "snapshot checkpoint state digest mismatch")
                active_checkpoint = item["entry_hash"]
                previous_delta_hash = None
            else:
                material = self._delta_material(
                    sequence=item["sequence"],
                    base_checkpoint_hash=item["base_checkpoint_hash"],
                    previous_delta_hash=item["previous_delta_hash"],
                    previous_entry_hash=item["previous_entry_hash"],
                    resulting_state_digest=item["state_digest"],
                    delta=payload, created_at_utc=item["created_at_utc"])
                if (active_checkpoint is None or
                        item["base_checkpoint_hash"] != active_checkpoint):
                    raise SnapshotChainIntegrityError(
                        "snapshot delta has an unknown base")
                if item["previous_entry_hash"] != previous_entry_hash:
                    raise SnapshotChainIntegrityError(
                        "snapshot delta chain mismatch")
                if item["previous_delta_hash"] != previous_delta_hash:
                    raise SnapshotChainIntegrityError(
                        "snapshot previous delta mismatch")
                previous_delta_hash = item["entry_hash"]
            if _digest(material) != item["entry_hash"]:
                raise SnapshotChainIntegrityError("snapshot entry hash mismatch")
            previous_entry_hash = item["entry_hash"]
        last = entries[-1]
        if (last["sequence"] != head["sequence"] or
                last["entry_kind"] != head["entry_kind"] or
                last["entry_hash"] != head["entry_hash"] or
                last["state_digest"] != head["state_digest"] or
                active_checkpoint != head["base_checkpoint_hash"]):
            raise SnapshotChainIntegrityError(
                "snapshot head contradicts its chain")
        self._last_verify_ms = round(
            (time.perf_counter() - started) * 1000, 3)
        return entries

    def _load_legacy_latest(self):
        row = self._connection.execute("""
            SELECT snapshot_digest,payload_json
              FROM shadow_evidence_work_snapshot_v1
          ORDER BY captured_at_utc DESC,rowid DESC LIMIT 1
        """).fetchone()
        if row is None:
            return None
        try:
            payload = json.loads(row["payload_json"])
        except (TypeError, ValueError):
            raise SnapshotChainIntegrityError(
                "legacy work snapshot payload is invalid") from None
        _validate_payload(payload)
        if _digest(payload) != row["snapshot_digest"]:
            raise SnapshotChainIntegrityError(
                "legacy work snapshot digest mismatch")
        return payload

    def _load_latest_internal(self):
        head = self._head()
        if head is None:
            if self._entries():
                raise SnapshotChainIntegrityError(
                    "snapshot entries exist without durable head")
            return self._load_legacy_latest()
        if (self._cache is not None and
                self._cache_head_hash == head["entry_hash"]):
            return self._cache
        entries = self._verify_chain(head)
        started = time.perf_counter()
        checkpoint_index = max(
            index for index, item in enumerate(entries)
            if item["entry_kind"] == "CHECKPOINT")
        checkpoint = entries[checkpoint_index]
        state = json.loads(checkpoint["payload_json"])
        _validate_payload(state)
        if _digest(state) != checkpoint["state_digest"]:
            raise SnapshotChainIntegrityError(
                "snapshot checkpoint reconstruction mismatch")
        for item in entries[checkpoint_index + 1:]:
            if item["entry_kind"] != "DELTA":
                raise SnapshotChainIntegrityError(
                    "snapshot chain changed checkpoint unexpectedly")
            state = apply_structured_delta(
                state, json.loads(item["payload_json"]))
            if _digest(state) != item["state_digest"]:
                raise SnapshotChainIntegrityError(
                    "snapshot delta resulting digest mismatch")
        if _digest(state) != head["state_digest"]:
            raise SnapshotChainIntegrityError(
                "snapshot reconstruction contradicts head")
        self._last_reconstruct_ms = round(
            (time.perf_counter() - started) * 1000, 3)
        self._cache = state
        self._cache_head_hash = head["entry_hash"]
        return state

    def load_latest_snapshot(self):
        state = self._load_latest_internal()
        return None if state is None else deepcopy(state)

    def _chain_metrics(self, head):
        if head is None:
            return 0, 0, 0, None
        checkpoint = self._connection.execute("""
            SELECT sequence FROM shadow_evidence_work_checkpoint_v1
             WHERE checkpoint_hash=?
        """, (head["base_checkpoint_hash"],)).fetchone()
        if checkpoint is None:
            raise SnapshotChainIntegrityError("snapshot head base is unknown")
        delta_rows = self._connection.execute("""
            SELECT COUNT(*),COALESCE(SUM(LENGTH(CAST(delta_json AS BLOB))),0)
              FROM shadow_evidence_work_delta_v1
             WHERE base_checkpoint_hash=? AND sequence<=?
        """, (head["base_checkpoint_hash"], head["sequence"])).fetchone()
        return int(delta_rows[0]), int(delta_rows[1]), int(checkpoint[0]), \
            head["base_checkpoint_hash"]

    def capture(self, payload, *, primary_keys=None, captured_at_utc,
                force_checkpoint=False, failpoint=None):
        """Atomically append a checkpoint/delta and advance the durable head."""
        _validate_payload(payload)
        if not force_checkpoint:
            primary_keys = _validate_primary_keys(payload, primary_keys)
        captured_at = utc_timestamp(captured_at_utc)
        current = self._load_latest_internal()
        state_digest = _digest(payload)
        logical_bytes = _byte_length(payload)
        head = self._head()
        if (not force_checkpoint and head is not None and
                head["state_digest"] == state_digest):
            return state_digest
        sequence = 1 if head is None else head["sequence"] + 1
        previous_entry_hash = None if head is None else head["entry_hash"]
        delta = None
        delta_count = delta_bytes = 0
        base_checkpoint_hash = None
        if head is not None:
            delta_count, delta_bytes, _base_sequence, base_checkpoint_hash = \
                self._chain_metrics(head)
        if current is not None and not force_checkpoint:
            try:
                delta = structured_delta(current, payload, primary_keys)
            except ValueError:
                delta = None
                force_checkpoint = True
        if delta is None and current is not None and not force_checkpoint:
            return state_digest
        delta_payload_bytes = 0 if delta is None else _byte_length(delta)
        make_checkpoint = bool(
            head is None or force_checkpoint or
            delta_count >= self.checkpoint_delta_count or
            delta_bytes + delta_payload_bytes > self.checkpoint_delta_bytes or
            delta_payload_bytes >= logical_bytes)
        previous_delta_hash = (
            head["entry_hash"] if head is not None and
            head["entry_kind"] == "DELTA" else None)
        try:
            self._connection.execute("BEGIN IMMEDIATE")
            if make_checkpoint:
                material = self._checkpoint_material(
                    sequence=sequence,
                    previous_entry_hash=previous_entry_hash,
                    state_digest=state_digest, payload=payload,
                    created_at_utc=captured_at)
                entry_hash = _digest(material)
                self._connection.execute("""
                    INSERT INTO shadow_evidence_work_checkpoint_v1
                    VALUES(?,?,?,?,?,?,?,?)
                """, (entry_hash, sequence, previous_entry_hash,
                      state_digest, _encoded(payload), logical_bytes,
                      captured_at, SNAPSHOT_DELTA_SCHEMA))
                entry_kind = "CHECKPOINT"
                base_checkpoint_hash = entry_hash
            else:
                material = self._delta_material(
                    sequence=sequence,
                    base_checkpoint_hash=base_checkpoint_hash,
                    previous_delta_hash=previous_delta_hash,
                    previous_entry_hash=previous_entry_hash,
                    resulting_state_digest=state_digest, delta=delta,
                    created_at_utc=captured_at)
                entry_hash = _digest(material)
                self._connection.execute("""
                    INSERT INTO shadow_evidence_work_delta_v1
                    VALUES(?,?,?,?,?,?,?,?,?,?)
                """, (entry_hash, sequence, base_checkpoint_hash,
                      previous_delta_hash, previous_entry_hash,
                      state_digest, _encoded(delta), logical_bytes,
                      captured_at, SNAPSHOT_DELTA_SCHEMA))
                entry_kind = "DELTA"
            if failpoint in {"AFTER_ENTRY_INSERT", "BEFORE_HEAD_UPDATE"}:
                raise SnapshotCrashInjection(failpoint)
            self._connection.execute("""
                INSERT INTO shadow_evidence_work_snapshot_head_v1
                VALUES('work',?,?,?,?,?,?,?)
                ON CONFLICT(head_key) DO UPDATE SET
                    sequence=excluded.sequence,
                    entry_kind=excluded.entry_kind,
                    entry_hash=excluded.entry_hash,
                    base_checkpoint_hash=excluded.base_checkpoint_hash,
                    state_digest=excluded.state_digest,
                    updated_at_utc=excluded.updated_at_utc,
                    schema_version=excluded.schema_version
            """, (sequence, entry_kind, entry_hash, base_checkpoint_hash,
                  state_digest, captured_at, SNAPSHOT_DELTA_SCHEMA))
            if failpoint == "AFTER_HEAD_UPDATE":
                raise SnapshotCrashInjection(failpoint)
            self._connection.commit()
        except Exception:
            self._connection.rollback()
            raise
        self._cache = deepcopy(payload)
        self._cache_head_hash = entry_hash
        return state_digest

    def events(self):
        """Return logical capture events for replay chronology export."""
        head = self._head()
        if head is None:
            entries = self._entries()
            if entries:
                raise SnapshotChainIntegrityError(
                    "snapshot entries exist without durable head")
        else:
            entries = self._verify_chain(head)
        return tuple({
            "sequence": item["sequence"],
            "entry_kind": item["entry_kind"],
            "entry_hash": item["entry_hash"],
            "state_digest": item["state_digest"],
            "captured_at_utc": item["created_at_utc"],
        } for item in entries)

    def compact_offline(self, *, marked_at_utc):
        """Append a verified checkpoint, then mark older entries reclaimable."""
        state = self.load_latest_snapshot()
        if state is None:
            return {"state_digest": None, "reclaimable_entries": 0}
        before = self._head()
        self.capture(
            state, captured_at_utc=marked_at_utc, force_checkpoint=True)
        after = self._head()
        # Do not let the write-through cache stand in for verification of what
        # SQLite actually persisted.  Reconstruct and verify the new chain
        # before any prior entry is marked reclaimable.
        self._cache = None
        self._cache_head_hash = None
        reconstructed = self.load_latest_snapshot()
        if reconstructed != state or _digest(reconstructed) != after["state_digest"]:
            raise SnapshotChainIntegrityError(
                "offline compaction checkpoint did not verify")
        entries = [item for item in self._entries()
                   if item["sequence"] < after["sequence"]]
        with self._connection:
            for item in entries:
                self._connection.execute("""
                    INSERT OR IGNORE INTO
                    shadow_evidence_work_snapshot_retention_v1
                    VALUES(?,?,?,?,?,?)
                """, (item["entry_hash"], item["entry_kind"],
                      item["sequence"], after["entry_hash"],
                      utc_timestamp(marked_at_utc), SNAPSHOT_DELTA_SCHEMA))
        return {
            "state_digest": after["state_digest"],
            "checkpoint_hash": after["entry_hash"],
            "prior_head_hash": None if before is None else before["entry_hash"],
            "reclaimable_entries": len(entries),
        }

    def stats(self):
        legacy = self._connection.execute("""
            SELECT COUNT(*),
                   COALESCE(SUM(LENGTH(CAST(payload_json AS BLOB))),0)
              FROM shadow_evidence_work_snapshot_v1
        """).fetchone()
        checkpoints = self._connection.execute("""
            SELECT COUNT(*),
                   COALESCE(SUM(LENGTH(CAST(payload_json AS BLOB))),0),
                   COALESCE(SUM(logical_bytes),0)
              FROM shadow_evidence_work_checkpoint_v1
        """).fetchone()
        deltas = self._connection.execute("""
            SELECT COUNT(*),
                   COALESCE(SUM(LENGTH(CAST(delta_json AS BLOB))),0),
                   COALESCE(SUM(logical_bytes),0),
                   COALESCE(AVG(LENGTH(CAST(delta_json AS BLOB))),0)
              FROM shadow_evidence_work_delta_v1
        """).fetchone()
        head = self._head()
        latest_logical_bytes = 0
        max_chain = 0
        if head is not None:
            row = self._connection.execute("""
                SELECT logical_bytes FROM shadow_evidence_work_checkpoint_v1
                 WHERE sequence=?
                UNION ALL
                SELECT logical_bytes FROM shadow_evidence_work_delta_v1
                 WHERE sequence=?
            """, (head["sequence"], head["sequence"])).fetchone()
            latest_logical_bytes = int(row[0])
            max_chain = int(self._connection.execute("""
                SELECT COALESCE(MAX(amount),0) FROM (
                    SELECT COUNT(*) AS amount
                      FROM shadow_evidence_work_delta_v1
                  GROUP BY base_checkpoint_hash
                )
            """).fetchone()[0])
        elif int(legacy[0]):
            latest_logical_bytes = int(self._connection.execute("""
                SELECT LENGTH(CAST(payload_json AS BLOB))
                  FROM shadow_evidence_work_snapshot_v1
              ORDER BY captured_at_utc DESC,rowid DESC LIMIT 1
            """).fetchone()[0])
        physical = int(legacy[1]) + int(checkpoints[1]) + int(deltas[1])
        logical = int(legacy[1]) + int(checkpoints[2]) + int(deltas[2])
        return {
            "work_snapshots": int(legacy[0]) + int(checkpoints[0]) + int(deltas[0]),
            "snapshot_full_checkpoints": int(checkpoints[0]),
            "snapshot_deltas": int(deltas[0]),
            "snapshot_logical_bytes": logical,
            "snapshot_physical_bytes": physical,
            "snapshot_dedup_saved_bytes": max(0, logical - physical),
            "snapshot_payload_bytes": physical,
            "snapshot_latest_payload_bytes": latest_logical_bytes,
            "snapshot_amplification_ratio": round(
                physical / max(1, latest_logical_bytes), 3),
            "average_delta_bytes": round(float(deltas[3]), 3),
            "max_delta_chain_length": max_chain,
            "reconstruct_ms": self._last_reconstruct_ms,
            "verify_ms": self._last_verify_ms,
        }
