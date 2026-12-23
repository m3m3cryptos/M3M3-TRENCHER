"""Local, append-only receipts for Wallet RPC functional effects.

Receipts are written on the same SQLite connection and inside the same local
transaction as the canonical effect they certify.  They do not attempt to
provide cross-database atomicity or adversarial tamper resistance; their job is
to detect accidental partial restores and divergent replays.
"""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
import sqlite3

from m3m3.storage.database_identity_v1 import DatabaseIdentityV1


FUNCTIONAL_EFFECT_RECEIPT_TABLE = "functional_effect_receipt_v1"
FUNCTIONAL_EFFECT_RECEIPT_VERSION = "m3m3-functional-effect-receipt/v2"


def _now_utc():
    return datetime.now(timezone.utc).isoformat(
        timespec="microseconds").replace("+00:00", "Z")


def _required_text(value, name):
    if not isinstance(value, str) or not value or value != value.strip():
        raise ValueError(f"{name} required")
    return value


def canonical_effect_digest(payload):
    if isinstance(payload, str):
        encoded = payload
    else:
        encoded = json.dumps(
            payload, ensure_ascii=False, sort_keys=True,
            separators=(",", ":"))
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class FunctionalEffectProvenanceV1:
    """Immutable evidence coordinates that originated a functional effect."""

    source_chain: str
    source_signature: str
    source_wallets: tuple[str, ...]
    source_scope_key: str | None = None

    def __post_init__(self):
        _required_text(self.source_chain, "functional source chain")
        _required_text(self.source_signature, "functional source signature")
        if (type(self.source_wallets) is not tuple or not self.source_wallets or
                self.source_wallets != tuple(sorted(set(self.source_wallets)))):
            raise ValueError(
                "functional source wallets must be sorted, unique, and nonempty")
        for wallet in self.source_wallets:
            _required_text(wallet, "functional source wallet")
        if self.source_scope_key is not None:
            _required_text(self.source_scope_key, "functional source scope")

    def to_dict(self):
        return {
            "source_chain": self.source_chain,
            "source_signature": self.source_signature,
            "source_wallets": list(self.source_wallets),
            "source_scope_key": self.source_scope_key,
        }

    @classmethod
    def from_dict(cls, value):
        if not isinstance(value, dict):
            raise ValueError("functional effect provenance must be an object")
        if set(value) != {
                "source_chain", "source_signature", "source_wallets",
                "source_scope_key"}:
            raise ValueError("functional effect provenance fields contradict schema")
        wallets = value.get("source_wallets")
        if not isinstance(wallets, list):
            raise ValueError("functional source wallets must be an array")
        return cls(
            value.get("source_chain"), value.get("source_signature"),
            tuple(wallets),
            value.get("source_scope_key"))


def functional_effect_provenance(*, source_chain, source_signature,
                                 source_wallets, source_scope_key=None):
    if isinstance(source_wallets, str):
        raise ValueError("functional source wallets must be a collection")
    return FunctionalEffectProvenanceV1(
        source_chain, source_signature,
        tuple(sorted(set(source_wallets))), source_scope_key)


def _provenance_payload(provenance):
    if provenance is None:
        return None
    if not isinstance(provenance, FunctionalEffectProvenanceV1):
        raise ValueError("validated functional effect provenance required")
    return provenance.to_dict()


def _provenance_json(provenance):
    return json.dumps(
        _provenance_payload(provenance), ensure_ascii=False, sort_keys=True,
        separators=(",", ":"))


def _receipt_hash(*, database_instance_id, role, sequence, effect_identity,
                  effect_kind, effect_digest, previous_receipt_hash,
                  provenance=None):
    payload = {
        "database_instance_id": database_instance_id,
        "effect_digest": effect_digest,
        "effect_identity": effect_identity,
        "effect_kind": effect_kind,
        "previous_receipt_hash": previous_receipt_hash,
        "receipt_sequence": sequence,
        "receipt_version": FUNCTIONAL_EFFECT_RECEIPT_VERSION,
        "role": role,
        "provenance": _provenance_payload(provenance),
    }
    encoded = json.dumps(
        payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class FunctionalEffectReceiptV1:
    database_instance_id: str
    role: str
    receipt_sequence: int
    effect_identity: str
    effect_kind: str
    effect_digest: str
    previous_receipt_hash: str | None
    receipt_hash: str
    created_at_utc: str
    provenance: FunctionalEffectProvenanceV1 | None = None

    def __post_init__(self):
        if (not isinstance(self.database_instance_id, str) or
                len(self.database_instance_id) != 32):
            raise ValueError("functional receipt database instance ID required")
        _required_text(self.role, "functional receipt role")
        if type(self.receipt_sequence) is not int or self.receipt_sequence < 1:
            raise ValueError("functional receipt sequence must be positive")
        _required_text(self.effect_identity, "functional effect identity")
        _required_text(self.effect_kind, "functional effect kind")
        if (self.provenance is not None and not isinstance(
                self.provenance, FunctionalEffectProvenanceV1)):
            raise ValueError("validated functional effect provenance required")
        if (len(self.effect_digest) != 64 or len(self.receipt_hash) != 64 or
                (self.previous_receipt_hash is not None and
                 len(self.previous_receipt_hash) != 64)):
            raise ValueError("functional receipt hashes must be SHA-256")
        expected = _receipt_hash(
            database_instance_id=self.database_instance_id,
            role=self.role, sequence=self.receipt_sequence,
            effect_identity=self.effect_identity,
            effect_kind=self.effect_kind, effect_digest=self.effect_digest,
            previous_receipt_hash=self.previous_receipt_hash,
            provenance=self.provenance)
        if self.receipt_hash != expected:
            raise ValueError("functional effect receipt hash mismatch")


def ensure_functional_effect_receipt_schema(connection):
    if not isinstance(connection, sqlite3.Connection):
        raise ValueError("SQLite connection required")
    existing = connection.execute("""
        SELECT 1 FROM sqlite_master
         WHERE type='table' AND name=?
    """, (FUNCTIONAL_EFFECT_RECEIPT_TABLE,)).fetchone()
    expected_columns = (
        "receipt_sequence", "database_instance_id", "role",
        "effect_identity", "effect_kind", "effect_digest",
        "previous_receipt_hash", "receipt_hash", "created_at_utc",
        "provenance_json", "receipt_version",
    )
    if existing is not None:
        actual_columns = tuple(row[1] for row in connection.execute(
            f"PRAGMA table_info({FUNCTIONAL_EFFECT_RECEIPT_TABLE})"))
        if actual_columns != expected_columns:
            raise ValueError(
                "incompatible functional receipt schema requires an explicit "
                "offline migration; automatic migration is disabled")
        versions = {row[0] for row in connection.execute(f"""
            SELECT DISTINCT receipt_version
              FROM {FUNCTIONAL_EFFECT_RECEIPT_TABLE}
        """)}
        if versions - {FUNCTIONAL_EFFECT_RECEIPT_VERSION}:
            raise ValueError(
                "incompatible functional receipt version requires an explicit "
                "offline migration")
        triggers = {row[0] for row in connection.execute(f"""
            SELECT name FROM sqlite_master
             WHERE type='trigger' AND tbl_name='{FUNCTIONAL_EFFECT_RECEIPT_TABLE}'
        """)}
        if triggers != {"fer_no_update", "fer_no_delete"}:
            raise ValueError(
                "incomplete functional receipt schema requires an explicit "
                "offline migration")
        return
    connection.executescript(f"""
        CREATE TABLE IF NOT EXISTS {FUNCTIONAL_EFFECT_RECEIPT_TABLE} (
            receipt_sequence INTEGER PRIMARY KEY,
            database_instance_id TEXT NOT NULL
                CHECK(length(database_instance_id)=32),
            role TEXT NOT NULL,
            effect_identity TEXT NOT NULL,
            effect_kind TEXT NOT NULL,
            effect_digest TEXT NOT NULL CHECK(length(effect_digest)=64),
            previous_receipt_hash TEXT
                CHECK(previous_receipt_hash IS NULL OR
                      length(previous_receipt_hash)=64),
            receipt_hash TEXT NOT NULL UNIQUE CHECK(length(receipt_hash)=64),
            created_at_utc TEXT NOT NULL,
            provenance_json TEXT NOT NULL CHECK(json_valid(provenance_json)),
            receipt_version TEXT NOT NULL
                CHECK(receipt_version='{FUNCTIONAL_EFFECT_RECEIPT_VERSION}'),
            UNIQUE(effect_kind,effect_identity),
            CHECK((receipt_sequence=1)=(previous_receipt_hash IS NULL))
        );
        CREATE TRIGGER IF NOT EXISTS fer_no_update
        BEFORE UPDATE ON {FUNCTIONAL_EFFECT_RECEIPT_TABLE}
        BEGIN
            SELECT RAISE(ABORT,'functional effect receipts are immutable');
        END;
        CREATE TRIGGER IF NOT EXISTS fer_no_delete
        BEFORE DELETE ON {FUNCTIONAL_EFFECT_RECEIPT_TABLE}
        BEGIN
            SELECT RAISE(ABORT,'functional effect receipts are immutable');
        END;
    """)


def _row_receipt(row):
    values = list(row)
    encoded = json.loads(values.pop())
    provenance = (None if encoded is None else
                  FunctionalEffectProvenanceV1.from_dict(encoded))
    return FunctionalEffectReceiptV1(*values, provenance)


def read_functional_effect_receipt(connection, sequence):
    if type(sequence) is not int or sequence < 1:
        raise ValueError("functional receipt sequence must be positive")
    row = connection.execute(f"""
        SELECT database_instance_id,role,receipt_sequence,effect_identity,
               effect_kind,effect_digest,previous_receipt_hash,receipt_hash,
               created_at_utc,provenance_json
          FROM {FUNCTIONAL_EFFECT_RECEIPT_TABLE}
         WHERE receipt_sequence=?
    """, (sequence,)).fetchone()
    return None if row is None else _row_receipt(row)


def read_functional_effect_receipt_by_identity(
        connection, *, effect_kind, effect_identity):
    kind = _required_text(effect_kind, "functional effect kind")
    identity = _required_text(effect_identity, "functional effect identity")
    row = connection.execute(f"""
        SELECT database_instance_id,role,receipt_sequence,effect_identity,
               effect_kind,effect_digest,previous_receipt_hash,receipt_hash,
               created_at_utc,provenance_json
          FROM {FUNCTIONAL_EFFECT_RECEIPT_TABLE}
         WHERE effect_kind=? AND effect_identity=?
    """, (kind, identity)).fetchone()
    return None if row is None else _row_receipt(row)


def read_functional_effect_receipts_for_source(
        connection, *, source_chain, source_signature):
    """Return every durable receipt emitted by one source transaction."""
    chain = _required_text(source_chain, "functional source chain")
    signature = _required_text(
        source_signature, "functional source signature")
    rows = connection.execute(f"""
        SELECT database_instance_id,role,receipt_sequence,effect_identity,
               effect_kind,effect_digest,previous_receipt_hash,receipt_hash,
               created_at_utc,provenance_json
          FROM {FUNCTIONAL_EFFECT_RECEIPT_TABLE}
         WHERE json_extract(provenance_json,'$.source_chain')=?
           AND json_extract(provenance_json,'$.source_signature')=?
         ORDER BY receipt_sequence
    """, (chain, signature))
    return tuple(_row_receipt(row) for row in rows)


def append_functional_effect_receipt(
        connection, database_identity, *, effect_kind, effect_identity,
        canonical_payload, created_at_utc=None, provenance=None):
    if not isinstance(database_identity, DatabaseIdentityV1):
        raise ValueError("durable functional database identity required")
    kind = _required_text(effect_kind, "functional effect kind")
    identity = _required_text(effect_identity, "functional effect identity")
    if provenance is not None and not isinstance(
            provenance, FunctionalEffectProvenanceV1):
        raise ValueError("validated functional effect provenance required")
    digest = canonical_effect_digest(canonical_payload)
    existing = connection.execute(f"""
        SELECT database_instance_id,role,receipt_sequence,effect_identity,
               effect_kind,effect_digest,previous_receipt_hash,receipt_hash,
               created_at_utc,provenance_json
          FROM {FUNCTIONAL_EFFECT_RECEIPT_TABLE}
         WHERE effect_kind=? AND effect_identity=?
    """, (kind, identity)).fetchone()
    if existing is not None:
        receipt = _row_receipt(existing)
        if (receipt.database_instance_id !=
                database_identity.database_instance_id or
                receipt.role != database_identity.role or
                receipt.effect_digest != digest or
                receipt.provenance != provenance):
            raise sqlite3.IntegrityError(
                "conflicting functional effect receipt identity")
        return receipt

    tip = connection.execute(f"""
        SELECT receipt_sequence,receipt_hash
          FROM {FUNCTIONAL_EFFECT_RECEIPT_TABLE}
         ORDER BY receipt_sequence DESC LIMIT 1
    """).fetchone()
    sequence = 1 if tip is None else int(tip[0]) + 1
    previous = None if tip is None else tip[1]
    receipt_hash = _receipt_hash(
        database_instance_id=database_identity.database_instance_id,
        role=database_identity.role, sequence=sequence,
        effect_identity=identity, effect_kind=kind, effect_digest=digest,
        previous_receipt_hash=previous, provenance=provenance)
    created = _now_utc() if created_at_utc is None else _required_text(
        created_at_utc, "functional receipt timestamp")
    connection.execute(f"""
        INSERT INTO {FUNCTIONAL_EFFECT_RECEIPT_TABLE}(
            receipt_sequence,database_instance_id,role,effect_identity,
            effect_kind,effect_digest,previous_receipt_hash,receipt_hash,
            created_at_utc,provenance_json,receipt_version)
        VALUES(?,?,?,?,?,?,?,?,?,?,?)
    """, (
        sequence, database_identity.database_instance_id,
        database_identity.role, identity, kind, digest, previous,
        receipt_hash, created, _provenance_json(provenance),
        FUNCTIONAL_EFFECT_RECEIPT_VERSION,
    ))
    return read_functional_effect_receipt(connection, sequence)


def validate_functional_effect_receipt(
        connection, database_identity, *, receipt_sequence, receipt_hash):
    receipt = read_functional_effect_receipt(connection, receipt_sequence)
    if (receipt is None or
            receipt.database_instance_id != database_identity.database_instance_id or
            receipt.role != database_identity.role or
            receipt.receipt_hash != receipt_hash):
        raise ValueError("FUNCTIONAL_HISTORY_ROLLBACK_OR_DIVERGENCE")
    return receipt


class FunctionalEffectReceiptStoreMixin:
    """Small protocol shared by the five functional SQLite stores."""

    def _initialize_functional_effect_receipts(self):
        ensure_functional_effect_receipt_schema(self._connection)
        self._functional_effect_receipt_capture = None
        self._connection.commit()

    def _record_functional_effect(
            self, effect_kind, effect_identity, canonical_payload,
            *, created_at_utc=None, provenance=None):
        receipt = append_functional_effect_receipt(
            self._connection, self.database_identity,
            effect_kind=effect_kind, effect_identity=effect_identity,
            canonical_payload=canonical_payload,
            created_at_utc=created_at_utc, provenance=provenance)
        capture = self._functional_effect_receipt_capture
        if capture is not None and receipt not in capture:
            capture.append(receipt)
        return receipt

    @contextmanager
    def capture_functional_effect_receipts(self):
        if self._functional_effect_receipt_capture is not None:
            raise RuntimeError("functional receipt capture is already active")
        captured = []
        self._functional_effect_receipt_capture = captured
        try:
            yield captured
        finally:
            self._functional_effect_receipt_capture = None

    def functional_effect_receipt(self, receipt_sequence):
        return read_functional_effect_receipt(
            self._connection, receipt_sequence)

    def functional_effect_receipt_by_identity(
            self, *, effect_kind, effect_identity):
        return read_functional_effect_receipt_by_identity(
            self._connection, effect_kind=effect_kind,
            effect_identity=effect_identity)

    def functional_effect_receipts_for_source(
            self, *, source_chain, source_signature):
        return read_functional_effect_receipts_for_source(
            self._connection, source_chain=source_chain,
            source_signature=source_signature)

    def validate_functional_effect_receipt(
            self, *, receipt_sequence, receipt_hash):
        return validate_functional_effect_receipt(
            self._connection, self.database_identity,
            receipt_sequence=receipt_sequence, receipt_hash=receipt_hash)

    def functional_effect_receipt_count(self):
        return int(self._connection.execute(f"""
            SELECT COUNT(*) FROM {FUNCTIONAL_EFFECT_RECEIPT_TABLE}
        """).fetchone()[0])
