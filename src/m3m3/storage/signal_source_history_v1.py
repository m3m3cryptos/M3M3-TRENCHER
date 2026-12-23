"""Append-only point-in-time history for versioned signal source snapshots."""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
import re
import sqlite3
from types import MappingProxyType
from typing import Any, Mapping

from m3m3.events.feature_evidence_v1 import acquired_decision_values_v1
from m3m3.events.wallet_v1 import utc_timestamp
from m3m3.storage.local_evidence_v1 import migration_metrics


SIGNAL_SOURCE_HISTORY_SCHEMA_V1 = "m3m3-signal-source-history/v1"
SIGNAL_SOURCE_COMPONENTS_V1 = frozenset({
    "wallet", "lineage", "activity", "market_watch", "market", "liquidity",
    "security", "holder", "developer", "migration",
})


def _canonical_json(value: Mapping[str, Any]) -> str:
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=True,
        allow_nan=False,
    )


def _digest(value: Mapping[str, Any]) -> str:
    return hashlib.sha256(_canonical_json(value).encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class SignalSourceHistoryRecordV1:
    record_id: str
    component: str
    chain: str
    network: str
    token_address: str
    observed_at_utc: str | None
    persisted_at_utc: str
    source_name: str
    source_version: str
    source_identity: str
    source_digest: str
    payload: Mapping[str, Any]
    schema_version: str = SIGNAL_SOURCE_HISTORY_SCHEMA_V1

    def __post_init__(self) -> None:
        if self.component not in SIGNAL_SOURCE_COMPONENTS_V1:
            raise ValueError("unsupported signal source component")
        for name in (
            "record_id", "chain", "network", "token_address", "source_name",
            "source_version", "source_identity",
        ):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip() or value != value.strip():
                raise ValueError(f"{name} must be a nonempty trimmed string")
        if not re.fullmatch(r"[0-9a-f]{64}", self.record_id):
            raise ValueError("record_id must be lowercase SHA-256")
        if not re.fullmatch(r"[0-9a-f]{64}", self.source_digest):
            raise ValueError("source_digest must be lowercase SHA-256")
        if self.observed_at_utc is not None:
            object.__setattr__(self, "observed_at_utc", utc_timestamp(self.observed_at_utc))
        object.__setattr__(self, "persisted_at_utc", utc_timestamp(self.persisted_at_utc))
        if self.schema_version != SIGNAL_SOURCE_HISTORY_SCHEMA_V1:
            raise ValueError("unsupported signal source history schema")
        payload = dict(self.payload)
        if _digest(payload) != self.source_digest:
            raise ValueError("signal source payload digest mismatch")
        if "fused_projection" in payload or "producer_available_at_utc" in payload:
            identity = {name: getattr(self, name) for name in (
                "schema_version", "component", "chain", "network", "token_address", "observed_at_utc",
                "persisted_at_utc", "source_name", "source_version", "source_identity", "source_digest",
            )}
            if (self.record_id != _digest(identity) or self.observed_at_utc is None
                    or self.observed_at_utc > self.persisted_at_utc):
                raise ValueError("source history identity mismatch")
        if "fused_projection" in payload:
            fields = payload["fused_projection"]
            clocks = {name: field["observed_at_utc"] for name, field in fields.items() if "observed_at_utc" in field}
            boundary = payload.get("producer_available_at_utc", self.persisted_at_utc)
            joined_at = clocks["liquidity_usd"] if self.component == "liquidity" else min(clocks.values())
            if self.observed_at_utc != joined_at or any(
                not observed <= fields[name].get("available_at_utc", boundary) <= boundary for name, observed in clocks.items()
            ):
                raise ValueError("fused projection history chronology mismatch")
        object.__setattr__(self, "payload", MappingProxyType(payload))


SCHEMA_SQL = f"""
CREATE TABLE IF NOT EXISTS signal_source_history_v1 (
    record_id TEXT PRIMARY KEY,
    component TEXT NOT NULL,
    chain TEXT NOT NULL,
    network TEXT NOT NULL,
    token_address TEXT NOT NULL,
    observed_at_utc TEXT,
    persisted_at_utc TEXT NOT NULL,
    source_name TEXT NOT NULL,
    source_version TEXT NOT NULL,
    source_identity TEXT NOT NULL,
    source_digest TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    schema_version TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ssh_component_identity_time
    ON signal_source_history_v1(
        component,chain,network,token_address,persisted_at_utc,observed_at_utc,record_id
    );
CREATE UNIQUE INDEX IF NOT EXISTS ssh_source_identity_version
    ON signal_source_history_v1(
        component,chain,network,token_address,source_identity,persisted_at_utc
    );
CREATE TRIGGER IF NOT EXISTS ssh_no_update
    BEFORE UPDATE ON signal_source_history_v1 BEGIN
    SELECT RAISE(ABORT, 'signal source history is append-only'); END;
CREATE TRIGGER IF NOT EXISTS ssh_no_delete
    BEFORE DELETE ON signal_source_history_v1 BEGIN
    SELECT RAISE(ABORT, 'signal source history is append-only'); END;
"""


class _SignalSourceHistoryQueriesV1:
    _connection: sqlite3.Connection

    @staticmethod
    def _record(row: sqlite3.Row | tuple) -> SignalSourceHistoryRecordV1:
        values = dict(row)
        return SignalSourceHistoryRecordV1(
            record_id=values["record_id"], component=values["component"],
            chain=values["chain"], network=values["network"],
            token_address=values["token_address"],
            observed_at_utc=values["observed_at_utc"],
            persisted_at_utc=values["persisted_at_utc"],
            source_name=values["source_name"], source_version=values["source_version"],
            source_identity=values["source_identity"],
            source_digest=values["source_digest"],
            payload=json.loads(values["payload_json"]),
            schema_version=values["schema_version"],
        )

    def latest_at_or_before(
        self, *, component: str, chain: str, network: str,
        token_address: str, evaluated_at_utc: str, history_cut: int | None = None,
        market_snapshot_id: str | None = None,
    ) -> SignalSourceHistoryRecordV1 | None:
        evaluated = utc_timestamp(evaluated_at_utc)
        cut_filter = "" if history_cut is None else "AND rowid<=?"
        cut_args = () if history_cut is None else (history_cut,)
        snapshot_bound = market_snapshot_id is not None and component in {"market", "liquidity"}
        snapshot_filter = "AND source_name='canonical_fused_snapshot' AND source_identity=?" if snapshot_bound else ""
        snapshot_args = (market_snapshot_id,) if snapshot_bound else ()
        tie_break = "COALESCE(observed_at_utc,'') DESC,record_id DESC" if history_cut is None else "rowid DESC"
        row = self._connection.execute(
            f"""SELECT * FROM signal_source_history_v1
               WHERE component=? AND chain=? AND network=? AND token_address=?
                 AND persisted_at_utc<=?
                 AND (observed_at_utc IS NULL OR observed_at_utc<=?)
                 {cut_filter}
               {snapshot_filter}
               ORDER BY persisted_at_utc DESC,{tie_break}
               LIMIT 1""",
            (component, chain, network, token_address, evaluated, evaluated, *cut_args, *snapshot_args),
        ).fetchone()
        return None if row is None else self._record(row)

    def input_cut(self) -> int:
        return self._connection.execute(
            "SELECT COALESCE(MAX(rowid),0) FROM signal_source_history_v1",
        ).fetchone()[0]

    def match_acquisition(
        self, *, component: str, chain: str, network: str, token_address: str,
        observed_at_utc: str | None, evaluated_at_utc: str, source_name: str,
        values: Mapping[str, Any], record_id: str | None = None,
    ) -> SignalSourceHistoryRecordV1 | None:
        evaluated = utc_timestamp(evaluated_at_utc)
        if record_id is None:
            record = self.latest_at_or_before(
                component=component, chain=chain, network=network, token_address=token_address,
                evaluated_at_utc=evaluated,
            )
        else:
            # Historical snapshot references name an immutable row, even when
            # a newer source version is now the head.
            row = self._connection.execute(
                "SELECT * FROM signal_source_history_v1 WHERE record_id=?", (record_id,),
            ).fetchone()
            record = None if row is None else self._record(row)
        if record is None or (
            record.component, record.chain, record.network, record.token_address, record.source_name,
        ) != (component, chain, network, token_address, source_name):
            return None
        observed = record.observed_at_utc
        if (observed is None or not observed <= record.persisted_at_utc <= evaluated
                or (observed_at_utc is not None and observed != utc_timestamp(observed_at_utc))):
            return None
        data = record.payload.get("data")
        if component == "migration" and record.payload.get("payload_type") == "CapitalMigrationResult[]":
            data = migration_metrics(data)
        elif isinstance(data, list) and len(data) == 1:
            data = data[0]
        if isinstance(data, dict) and _canonical_json(acquired_decision_values_v1(source_name, data)) == (
            _canonical_json(acquired_decision_values_v1(source_name, values))
        ):
            return record
        return None

    def projection_at_or_before(self, *, component, chain, network, token_address, source_identity, evaluated_at_utc):
        row = self._connection.execute(
            """SELECT * FROM signal_source_history_v1 WHERE component=? AND chain=? AND network=?
               AND token_address=? AND source_identity=? AND persisted_at_utc<=?
               ORDER BY persisted_at_utc,record_id LIMIT 1""",
            (component, chain, network, token_address, source_identity, utc_timestamp(evaluated_at_utc)),
        ).fetchone()
        return None if row is None else self._record(row)

    def point_in_time_rejections(
        self, *, component: str, chain: str, network: str,
        token_address: str, evaluated_at_utc: str,
    ) -> int:
        evaluated = utc_timestamp(evaluated_at_utc)
        return int(self._connection.execute(
            """SELECT COUNT(*) FROM signal_source_history_v1
               WHERE component=? AND chain=? AND network=? AND token_address=?
                 AND (persisted_at_utc>? OR observed_at_utc>?)""",
            (component, chain, network, token_address, evaluated, evaluated),
        ).fetchone()[0])

    def has_any_at_or_before(
        self, *, chain: str, network: str, token_address: str,
        evaluated_at_utc: str, history_cut: int | None = None,
    ) -> bool:
        """Return whether any token-scoped source was durably available by T."""
        evaluated = utc_timestamp(evaluated_at_utc)
        if history_cut is None:
            return self._connection.execute(
                """SELECT 1 FROM signal_source_history_v1
                   WHERE chain=? AND network=? AND token_address=?
                     AND persisted_at_utc<=?
                     AND (observed_at_utc IS NULL OR observed_at_utc<=?)
                   LIMIT 1""",
                (chain, network, token_address, evaluated, evaluated),
            ).fetchone() is not None
        return self._connection.execute(
            """SELECT 1 FROM signal_source_history_v1
               WHERE chain=? AND network=? AND token_address=?
                 AND persisted_at_utc<=?
                 AND (observed_at_utc IS NULL OR observed_at_utc<=?)
                 AND rowid<=?
               LIMIT 1""",
            (chain, network, token_address, evaluated, evaluated, history_cut),
        ).fetchone() is not None

    def close(self) -> None:
        self._connection.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


class SignalSourceHistoryStoreV1(_SignalSourceHistoryQueriesV1):
    """Explicit writer used by source capture; materializers only call queries."""

    def __init__(self, path: str | Path):
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        self.path = path
        self._connection = sqlite3.connect(str(path))
        self._connection.row_factory = sqlite3.Row
        self._connection.executescript(SCHEMA_SQL)

    def accept_gmgn_fields(self, samples):
        """Keep the first clock and read identity for each unchanged selected GMGN field."""
        connection = self._connection
        connection.execute("""CREATE TABLE IF NOT EXISTS gmgn_field_heads_v1 (
            source_key TEXT PRIMARY KEY, content_json TEXT NOT NULL, accessed_at TEXT NOT NULL,
            first_observed TEXT NOT NULL, first_access TEXT NOT NULL, identity TEXT NOT NULL
        )""")
        accepted = []
        with connection:
            connection.execute("BEGIN IMMEDIATE")
            for key, content, observed, accessed, identity in samples:
                head = connection.execute(
                    """SELECT content_json,accessed_at,first_observed,first_access,identity
                       FROM gmgn_field_heads_v1 WHERE source_key=?""", (key,),
                ).fetchone()
                if head is not None and content == head["content_json"]:
                    accepted.append((head["first_observed"], head["first_access"], head["identity"]))
                    connection.execute("UPDATE gmgn_field_heads_v1 SET accessed_at=MAX(accessed_at,?) WHERE source_key=?",
                                       (accessed, key))
                    continue
                if head is not None and accessed < head["accessed_at"]:
                    accepted.append(None)
                    continue
                connection.execute(
                    "INSERT OR REPLACE INTO gmgn_field_heads_v1 VALUES(?,?,?,?,?,?)",
                    (key, content, accessed, observed, accessed, identity),
                )
                accepted.append((observed, accessed, identity))
        return accepted

    def accept_rpc_inputs(self, chain, network, token_address, samples, *, evaluated_at: str, combined: bool) -> str | None:
        """Resolve RPC input clocks independently of the optional comparison journal."""
        from m3m3.decision.evidence_provenance_contract_v1 import (
            EvidenceContentSchemaV1, EvidenceKindV1, SourceKeyV1, state_read_is_older,
        )

        connection = self._connection
        connection.execute("""CREATE TABLE IF NOT EXISTS acquired_rpc_reads_v1 (
            sequence INTEGER PRIMARY KEY, source_key TEXT NOT NULL, identity TEXT NOT NULL,
            content_digest TEXT NOT NULL, observed_at TEXT NOT NULL, slot_watermark INTEGER,
            accepted_at TEXT NOT NULL, available_at TEXT NOT NULL, UNIQUE(source_key, identity)
        )""")
        connection.execute("""CREATE INDEX IF NOT EXISTS acquired_rpc_reads_v1_head
            ON acquired_rpc_reads_v1(source_key,sequence DESC)""")
        deferred = not combined and any(sample.deferred for sample in samples)
        times = []
        updates = []
        with connection:
            connection.execute("BEGIN IMMEDIATE")
            for sample in samples:
                source = SourceKeyV1(chain, network, "token", token_address, "solana_rpc", "token_evidence",
                                     sample.operation, 1)
                prior = connection.execute(
                    "SELECT accepted_at, available_at FROM acquired_rpc_reads_v1 WHERE source_key=? AND identity=?",
                    (source.source_key, sample.identity),
                ).fetchone()
                if prior is not None:
                    if prior["available_at"] > evaluated_at:
                        return None
                    times.append(prior["accepted_at"])
                    continue
                if sample.deferred:
                    return None
                head = connection.execute(
                    "SELECT * FROM acquired_rpc_reads_v1 WHERE source_key=? ORDER BY sequence DESC LIMIT 1",
                    (source.source_key,),
                ).fetchone()
                observed, slot = sample.observed_at_utc, sample.slot
                schema = EvidenceContentSchemaV1(EvidenceKindV1.STATE, source.fact, 1, frozenset(sample.content))
                content = schema.digest(sample.content)
                accepted = observed
                available = evaluated_at
                equal = False
                if head is not None:
                    if state_read_is_older(observed, slot, head["observed_at"], head["slot_watermark"]):
                        return None
                    equal = content == head["content_digest"]
                    if equal:
                        accepted = head["accepted_at"]
                        available = head["available_at"]
                    if slot is None:
                        slot = head["slot_watermark"]
                if available > evaluated_at or (deferred and not equal):
                    return None
                if not deferred:
                    updates.append((source.source_key, sample.identity, content, observed, slot, accepted, available))
                times.append(accepted)
            connection.executemany(
                """INSERT INTO acquired_rpc_reads_v1
                   (source_key,identity,content_digest,observed_at,slot_watermark,accepted_at,available_at)
                   VALUES(?,?,?,?,?,?,?)""",
                updates,
            )
        return min(times)

    def append(
        self, *, component: str, chain: str, network: str, token_address: str,
        observed_at_utc: str | None, persisted_at_utc: str,
        source_name: str, source_version: str, source_identity: str,
        payload: Mapping[str, Any],
    ) -> str:
        payload_value = dict(payload)
        payload_json = _canonical_json(payload_value)
        source_digest = hashlib.sha256(payload_json.encode("utf-8")).hexdigest()
        observed = None if observed_at_utc is None else utc_timestamp(observed_at_utc)
        persisted = utc_timestamp(persisted_at_utc)
        identity = {
            "schema_version": SIGNAL_SOURCE_HISTORY_SCHEMA_V1,
            "component": component, "chain": chain, "network": network,
            "token_address": token_address, "observed_at_utc": observed,
            "persisted_at_utc": persisted, "source_name": source_name,
            "source_version": source_version, "source_identity": source_identity,
            "source_digest": source_digest,
        }
        record_id = _digest(identity)
        record = SignalSourceHistoryRecordV1(
            record_id, component, chain, network, token_address, observed,
            persisted, source_name, source_version, source_identity,
            source_digest, payload_value,
        )
        with self._connection:
            existing = self._connection.execute(
                "SELECT * FROM signal_source_history_v1 WHERE record_id=?", (record_id,),
            ).fetchone()
            if existing is not None:
                if self._record(existing) != record:
                    raise sqlite3.IntegrityError("conflicting signal source history identity")
                return record_id
            self._connection.execute(
                """INSERT INTO signal_source_history_v1(
                    record_id,component,chain,network,token_address,observed_at_utc,
                    persisted_at_utc,source_name,source_version,source_identity,
                    source_digest,payload_json,schema_version
                ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    record.record_id, record.component, record.chain, record.network,
                    record.token_address, record.observed_at_utc, record.persisted_at_utc,
                    record.source_name, record.source_version, record.source_identity,
                    record.source_digest, payload_json, record.schema_version,
                ),
            )
        return record_id


class SignalSourceHistoryReaderV1(_SignalSourceHistoryQueriesV1):
    """Read-only SQLite handle used by materializers and offline replay."""

    def __init__(self, path: str | Path, *, immutable: bool = False, timeout: float = 5.0):
        path = Path(path).resolve()
        self.path = path
        options = "?mode=ro&immutable=1" if immutable else "?mode=ro"
        self._connection = sqlite3.connect(path.as_uri() + options, uri=True, timeout=timeout)
        try:
            self._connection.row_factory = sqlite3.Row
            row = self._connection.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='signal_source_history_v1'"
            ).fetchone()
            if row is None:
                raise ValueError("signal source history schema is missing")
        except BaseException:
            self._connection.close()
            raise


__all__ = [
    "SIGNAL_SOURCE_COMPONENTS_V1", "SIGNAL_SOURCE_HISTORY_SCHEMA_V1",
    "SignalSourceHistoryReaderV1", "SignalSourceHistoryRecordV1",
    "SignalSourceHistoryStoreV1",
]
