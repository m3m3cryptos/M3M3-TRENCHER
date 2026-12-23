"""Durable read-only-RPC evidence archive for Wallet RPC shadow runs.

The archive is deliberately separate from both functional stores and the V6
work database.  Provider facts and normalized transaction evidence are
immutable: an exact replay is idempotent while the same identity with a
different payload fails closed.
"""
from __future__ import annotations

from dataclasses import asdict
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import sqlite3

from m3m3.events.solana_transaction_v1 import (
    CHAIN, SolanaEvidenceIntegrityError, solana_address,
)
from m3m3.ingestion.evm.wallet_v1 import canonical_json
from m3m3.ingestion.solana.wallet_activity_v1 import SolanaSignatureInfoV1
from m3m3.ingestion.solana.wallet_rpc_replay_v1 import (
    ReplayBoundaryV1, ReplayChronologyEventV1, ReplayChronologyV1,
    ReplayQuotePolicyV1, ReplaySignatureV1,
    ReplaySourceV1, ReplayWalletHistoryV1, WalletRpcReplayBundleV1,
    transaction_evidence_from_dict, write_replay_bundle,
)
from m3m3.storage.wallet_rpc_catchup_v1 import (
    WalletRpcCatchupStoreV1, WalletRpcDiscoveryPageItemV1,
)
from m3m3.storage.wallet_rpc_snapshot_delta_v1 import (
    DEFAULT_CHECKPOINT_DELTA_BYTES, DEFAULT_CHECKPOINT_DELTA_COUNT,
    SNAPSHOT_DELTA_TABLES, WORK_SNAPSHOT_PRIMARY_KEYS,
    WalletRpcSnapshotDeltaStoreV1,
)


SCHEMA_VERSION = "m3m3-wallet-rpc-shadow-evidence/v1"
_TABLES = {
    "shadow_evidence_metadata_v1", "shadow_evidence_cohort_v1",
    "shadow_evidence_signature_v1", "shadow_evidence_wallet_signature_v1",
    "shadow_evidence_page_v1", "shadow_evidence_transaction_v1",
    "shadow_evidence_hydration_failure_v1", "shadow_evidence_boundary_v1",
    "shadow_evidence_work_snapshot_v1",
} | SNAPSHOT_DELTA_TABLES


class ShadowEvidenceContradictionError(SolanaEvidenceIntegrityError):
    """An immutable provider/evidence identity was observed differently."""

    def __init__(self, message, *, identity_key=None, old_digest=None,
                 new_digest=None, differing_fields=()):
        super().__init__(message)
        self.identity_key = identity_key
        self.old_digest = old_digest
        self.new_digest = new_digest
        self.differing_fields = tuple(sorted(differing_fields))

    def diagnostic(self):
        return {
            "type": type(self).__name__,
            "message": str(self),
            "identity_key": self.identity_key,
            "old_digest": self.old_digest,
            "new_digest": self.new_digest,
            "differing_fields": list(self.differing_fields),
        }


def _utc_now():
    return (datetime.now(timezone.utc).isoformat(timespec="microseconds")
            .replace("+00:00", "Z"))


def _encoded(value):
    return canonical_json(value).decode("utf-8")


def _digest(value):
    return hashlib.sha256(canonical_json(value)).hexdigest()


def _signature_fact(item):
    if not isinstance(item, SolanaSignatureInfoV1):
        raise ValueError("validated Solana signature facts required")
    return {
        "signature": item.signature,
        "slot": item.slot,
        "block_time": item.block_time,
        "transaction_index": item.transaction_index,
        "error": item.error,
        "memo": item.memo,
        "confirmation_status": item.confirmation_status,
    }


def _canonical_signature_fact(fact, commitment):
    """Normalize provider finality to the requested commitment contract.

    At ``confirmed`` commitment, both ``confirmed`` and ``finalized`` satisfy
    the same observation.  Solana legitimately promotes the status between
    calls, so that monotonic provider field is not an immutable contradiction.
    Raw page responses remain archived separately and preserve the chronology
    of what the provider returned.
    """
    value = dict(fact)
    if (commitment == "confirmed" and
            value.get("confirmation_status") in {"confirmed", "finalized"}):
        value["confirmation_status"] = "confirmed"
    return value


def _replay_admits(fact, boundary):
    """Use the replay export boundary semantics for metrics and export."""
    if boundary is None:
        return True
    if fact["signature"] == boundary.signature:
        return False
    if fact["slot"] < boundary.slot:
        return False
    if (fact["slot"] == boundary.slot and
            fact["transaction_index"] is not None and
            boundary.transaction_index is not None and
            fact["transaction_index"] <= boundary.transaction_index):
        return False
    return True


def _different_fields(left, right):
    return tuple(sorted(
        key for key in set(left) | set(right) if left.get(key) != right.get(key)))


class WalletRpcShadowEvidenceStoreV1:
    """Append-safe evidence capture and deterministic V6.6.1 export."""

    def __init__(
            self, path, *, wallets=(), commitment="confirmed",
            snapshot_checkpoint_delta_count=DEFAULT_CHECKPOINT_DELTA_COUNT,
            snapshot_checkpoint_delta_bytes=DEFAULT_CHECKPOINT_DELTA_BYTES):
        self.path = Path(path).resolve()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        if commitment not in {"confirmed", "finalized"}:
            raise ValueError("unsupported shadow commitment")
        addresses = tuple(sorted({solana_address(item) for item in wallets}))
        self._connection = sqlite3.connect(self.path)
        self._connection.row_factory = sqlite3.Row
        self._connection.execute("PRAGMA foreign_keys=ON")
        self._connection.execute("PRAGMA synchronous=FULL")
        try:
            existing = {row[0] for row in self._connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'")}
            if existing - _TABLES:
                raise ValueError("shadow evidence requires a dedicated database")
            self._connection.executescript("""
                CREATE TABLE IF NOT EXISTS shadow_evidence_metadata_v1(
                    metadata_key TEXT PRIMARY KEY,
                    schema_version TEXT NOT NULL,
                    chain TEXT NOT NULL,
                    commitment TEXT NOT NULL,
                    created_at_utc TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS shadow_evidence_cohort_v1(
                    wallet_address TEXT PRIMARY KEY,
                    added_at_utc TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS shadow_evidence_signature_v1(
                    signature TEXT PRIMARY KEY,
                    slot INTEGER NOT NULL,
                    fact_json TEXT NOT NULL,
                    fact_digest TEXT NOT NULL,
                    first_captured_at_utc TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS shadow_evidence_page_v1(
                    page_id TEXT PRIMARY KEY,
                    wallet_address TEXT NOT NULL,
                    commitment TEXT NOT NULL,
                    request_json TEXT NOT NULL,
                    response_json TEXT NOT NULL,
                    captured_at_utc TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS shadow_page_wallet
                    ON shadow_evidence_page_v1(wallet_address,captured_at_utc);
                CREATE TABLE IF NOT EXISTS shadow_evidence_wallet_signature_v1(
                    wallet_address TEXT NOT NULL,
                    signature TEXT NOT NULL,
                    first_page_id TEXT NOT NULL,
                    first_item_ordinal INTEGER NOT NULL,
                    PRIMARY KEY(wallet_address,signature),
                    FOREIGN KEY(signature) REFERENCES shadow_evidence_signature_v1(signature),
                    FOREIGN KEY(first_page_id) REFERENCES shadow_evidence_page_v1(page_id)
                );
                CREATE TABLE IF NOT EXISTS shadow_evidence_transaction_v1(
                    signature TEXT PRIMARY KEY,
                    evidence_id TEXT NOT NULL UNIQUE,
                    evidence_json TEXT NOT NULL,
                    evidence_digest TEXT NOT NULL,
                    captured_at_utc TEXT NOT NULL,
                    FOREIGN KEY(signature) REFERENCES shadow_evidence_signature_v1(signature)
                );
                CREATE TABLE IF NOT EXISTS shadow_evidence_hydration_failure_v1(
                    failure_id TEXT PRIMARY KEY,
                    signature TEXT NOT NULL,
                    error_code TEXT NOT NULL,
                    observed_at_utc TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS shadow_evidence_boundary_v1(
                    wallet_address TEXT PRIMARY KEY,
                    signature TEXT NOT NULL,
                    slot INTEGER NOT NULL,
                    block_time INTEGER,
                    transaction_index INTEGER,
                    proof_kind TEXT NOT NULL,
                    confidence TEXT NOT NULL,
                    captured_at_utc TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS shadow_evidence_work_snapshot_v1(
                    snapshot_digest TEXT PRIMARY KEY,
                    payload_json TEXT NOT NULL,
                    captured_at_utc TEXT NOT NULL
                );
            """)
            metadata = self._connection.execute("""
                SELECT schema_version,chain,commitment
                  FROM shadow_evidence_metadata_v1 WHERE metadata_key='schema'
            """).fetchone()
            if metadata is None:
                self._connection.execute("""
                    INSERT INTO shadow_evidence_metadata_v1
                    VALUES('schema',?,?,?,?)
                """, (SCHEMA_VERSION, CHAIN, commitment, _utc_now()))
            elif tuple(metadata) != (SCHEMA_VERSION, CHAIN, commitment):
                raise ValueError("shadow evidence metadata contradicts runtime")
            for wallet in addresses:
                self._connection.execute("""
                    INSERT OR IGNORE INTO shadow_evidence_cohort_v1
                    VALUES(?,?)
                """, (wallet, _utc_now()))
            persisted = tuple(row[0] for row in self._connection.execute(
                "SELECT wallet_address FROM shadow_evidence_cohort_v1 ORDER BY 1"))
            if addresses and persisted != addresses:
                raise ShadowEvidenceContradictionError(
                    "shadow cohort contradicts the durable evidence archive")
            self._connection.commit()
            self.snapshot_store = WalletRpcSnapshotDeltaStoreV1(
                self._connection,
                checkpoint_delta_count=snapshot_checkpoint_delta_count,
                checkpoint_delta_bytes=snapshot_checkpoint_delta_bytes)
        except Exception:
            self._connection.close()
            raise

    @property
    def commitment(self):
        return self._connection.execute("""
            SELECT commitment FROM shadow_evidence_metadata_v1
             WHERE metadata_key='schema'
        """).fetchone()[0]

    @property
    def wallets(self):
        return tuple(row[0] for row in self._connection.execute(
            "SELECT wallet_address FROM shadow_evidence_cohort_v1 ORDER BY 1"))

    def capture_signature_page(self, wallet, rows, *, request, captured_at_utc=None):
        wallet = solana_address(wallet, "shadow wallet")
        if wallet not in self.wallets:
            raise ValueError("provider wallet is outside the shadow cohort")
        rows = tuple(rows)
        facts = tuple(_signature_fact(item) for item in rows)
        request_value = {
            "limit": request.get("limit"),
            "before": request.get("before"),
            "until": request.get("until"),
            "commitment": request.get("commitment", self.commitment),
        }
        page_payload = {
            "wallet_address": wallet,
            "commitment": self.commitment,
            "request": request_value,
            "response": facts,
        }
        page_id = _digest(page_payload)
        now = captured_at_utc or _utc_now()
        try:
            self._connection.execute("BEGIN IMMEDIATE")
            existing_page = self._connection.execute(
                "SELECT request_json,response_json FROM shadow_evidence_page_v1 WHERE page_id=?",
                (page_id,)).fetchone()
            expected_page = (_encoded(request_value), _encoded(facts))
            if existing_page is None:
                self._connection.execute("""
                    INSERT INTO shadow_evidence_page_v1
                    VALUES(?,?,?,?,?,?)
                """, (page_id, wallet, self.commitment, *expected_page, now))
            elif tuple(existing_page) != expected_page:
                raise ShadowEvidenceContradictionError(
                    "signature page identity has contradictory payload")
            for ordinal, fact in enumerate(facts):
                canonical = _canonical_signature_fact(fact, self.commitment)
                encoded, digest = _encoded(canonical), _digest(canonical)
                existing = self._connection.execute("""
                    SELECT fact_json,fact_digest FROM shadow_evidence_signature_v1
                     WHERE signature=?
                """, (fact["signature"],)).fetchone()
                if existing is None:
                    self._connection.execute("""
                        INSERT INTO shadow_evidence_signature_v1
                        VALUES(?,?,?,?,?)
                    """, (fact["signature"], fact["slot"], encoded, digest, now))
                else:
                    previous = json.loads(existing["fact_json"])
                    previous_canonical = _canonical_signature_fact(
                        previous, self.commitment)
                    if previous_canonical != canonical:
                        raise ShadowEvidenceContradictionError(
                            "signature identity has contradictory provider facts",
                            identity_key=f"{CHAIN}:{self.commitment}:{fact['signature']}",
                            old_digest=_digest(previous_canonical),
                            new_digest=digest,
                            differing_fields=_different_fields(
                                previous_canonical, canonical))
                self._connection.execute("""
                    INSERT OR IGNORE INTO shadow_evidence_wallet_signature_v1
                    VALUES(?,?,?,?)
                """, (wallet, fact["signature"], page_id, ordinal))
            self._connection.commit()
        except Exception:
            self._connection.rollback()
            raise
        return page_id

    def capture_transaction(self, evidence, *, captured_at_utc=None):
        # ``dataclasses.asdict`` retains tuples, while the portable replay
        # schema intentionally requires JSON arrays.  Round-trip through the
        # canonical encoder before validation and persistence.
        payload = json.loads(canonical_json(evidence.to_dict()))
        rebuilt = transaction_evidence_from_dict(payload)
        encoded, digest = _encoded(payload), _digest(payload)
        now = captured_at_utc or _utc_now()
        signature = rebuilt.signature
        fact = self._connection.execute(
            "SELECT slot FROM shadow_evidence_signature_v1 WHERE signature=?",
            (signature,)).fetchone()
        if fact is None:
            raise ValueError("transaction evidence has no captured signature fact")
        if fact[0] != rebuilt.slot:
            raise ShadowEvidenceContradictionError(
                "transaction slot contradicts captured signature",
                identity_key=f"{CHAIN}:{self.commitment}:{signature}",
                differing_fields=("slot",))
        existing = self._connection.execute("""
            SELECT evidence_id,evidence_json,evidence_digest
              FROM shadow_evidence_transaction_v1 WHERE signature=?
        """, (signature,)).fetchone()
        expected = (rebuilt.evidence_id, encoded, digest)
        if existing is not None:
            if tuple(existing) != expected:
                previous = json.loads(existing["evidence_json"])
                raise ShadowEvidenceContradictionError(
                    "transaction evidence identity has contradictory payload",
                    identity_key=f"{CHAIN}:{signature}",
                    old_digest=existing["evidence_digest"],
                    new_digest=digest,
                    differing_fields=_different_fields(previous, payload))
            return rebuilt.evidence_id
        with self._connection:
            self._connection.execute("""
                INSERT INTO shadow_evidence_transaction_v1
                VALUES(?,?,?,?,?)
            """, (signature, *expected, now))
        return rebuilt.evidence_id

    def get_transaction_evidence(self, signature):
        """Return immutable archived evidence without consulting the provider."""
        row = self._connection.execute("""
            SELECT evidence_json FROM shadow_evidence_transaction_v1
             WHERE signature=?
        """, (signature,)).fetchone()
        if row is None:
            return None
        return transaction_evidence_from_dict(json.loads(row["evidence_json"]))

    def record_hydration_failure(self, signature, error_code, *, observed_at_utc=None):
        if not isinstance(error_code, str) or not error_code:
            raise ValueError("hydration error code required")
        now = observed_at_utc or _utc_now()
        identity = _digest([signature, error_code, now])
        with self._connection:
            self._connection.execute("""
                INSERT OR IGNORE INTO shadow_evidence_hydration_failure_v1
                VALUES(?,?,?,?)
            """, (identity, signature, error_code, now))

    def record_boundary(self, wallet, info, *, captured_at_utc=None):
        wallet = solana_address(wallet, "shadow wallet")
        if wallet not in self.wallets:
            raise ValueError("boundary wallet is outside the shadow cohort")
        fact = _signature_fact(info)
        captured = self._connection.execute("""
            SELECT slot FROM shadow_evidence_signature_v1 WHERE signature=?
        """, (fact["signature"],)).fetchone()
        if captured is None or captured[0] != fact["slot"]:
            raise ValueError("boundary requires matching captured provider facts")
        now = captured_at_utc or _utc_now()
        expected = (
            fact["signature"], fact["slot"], fact["block_time"],
            fact["transaction_index"], "EXPLICIT_SIGNATURE_BOUNDARY", "VERIFIED",
        )
        existing = self._connection.execute("""
            SELECT signature,slot,block_time,transaction_index,proof_kind,confidence
              FROM shadow_evidence_boundary_v1 WHERE wallet_address=?
        """, (wallet,)).fetchone()
        if existing is not None:
            if tuple(existing) != expected:
                raise ShadowEvidenceContradictionError(
                    "shadow replay boundary changed after initialization")
            return
        with self._connection:
            self._connection.execute("""
                INSERT INTO shadow_evidence_boundary_v1
                VALUES(?,?,?,?,?,?,?,?)
            """, (wallet, *expected, now))

    def boundary_promotion_fact(self, wallet):
        """Return independently fingerprinted explicit seed-boundary proof."""
        wallet = solana_address(wallet, "shadow wallet")
        row = self._connection.execute("""
            SELECT signature,slot,block_time,transaction_index,
                   proof_kind,confidence
              FROM shadow_evidence_boundary_v1 WHERE wallet_address=?
        """, (wallet,)).fetchone()
        if row is None:
            return None
        boundary = {
            "wallet_address": wallet,
            "signature": row["signature"],
            "slot": row["slot"],
            "block_time": row["block_time"],
            "transaction_index": row["transaction_index"],
            "proof_kind": row["proof_kind"],
            "confidence": row["confidence"],
        }
        return boundary | {"evidence_digest": _digest({
            "archive_schema": SCHEMA_VERSION,
            "evidence_kind": "CAPTURED_SEED_BOUNDARY",
            "boundary": boundary,
        })}

    def capture_work_snapshot(self, work_store, *, captured_at_utc=None):
        """Persist lineage scope, generation and receipt context as one fact."""
        connection = work_store._connection
        tables = (
            "wallet_rpc_discovery_stream_v1", "wallet_rpc_generation_v1",
            "wallet_rpc_signature_v1", "wallet_rpc_discovery_page_v1",
            "wallet_rpc_generation_signature_v1", "wallet_rpc_obligation_v1",
            "wallet_rpc_obligation_required_receipt_v1",
            "wallet_rpc_scheduler_state_v1",
        )
        payload = {}
        primary_keys = {}
        for table in tables:
            rows = connection.execute(f"SELECT * FROM {table}").fetchall()
            payload[table] = sorted(
                (dict(row) for row in rows),
                key=lambda item: _encoded(item))
            key_rows = connection.execute(
                f"PRAGMA table_info({table})").fetchall()
            primary_keys[table] = tuple(
                row["name"] for row in sorted(
                    (row for row in key_rows if row["pk"]),
                    key=lambda row: row["pk"]))
            if primary_keys[table] != WORK_SNAPSHOT_PRIMARY_KEYS[table]:
                raise ShadowEvidenceContradictionError(
                    "work snapshot primary key contract changed")
        return self.snapshot_store.capture(
            payload, primary_keys=primary_keys,
            captured_at_utc=captured_at_utc or _utc_now())

    def load_latest_snapshot(self):
        """Return the latest complete logical state across legacy/new stores."""
        return self.snapshot_store.load_latest_snapshot()

    def compact_work_snapshots_offline(self, *, marked_at_utc=None):
        """Create a verified checkpoint and mark, but never delete, old data."""
        return self.snapshot_store.compact_offline(
            marked_at_utc=marked_at_utc or _utc_now())

    def stats(self):
        scalar = lambda sql: int(self._connection.execute(sql).fetchone()[0])
        signatures = scalar("SELECT COUNT(*) FROM shadow_evidence_signature_v1")
        evidence = scalar("SELECT COUNT(*) FROM shadow_evidence_transaction_v1")
        missing = 0
        for wallet in self.wallets:
            boundary_row = self._connection.execute("""
                SELECT signature,slot,block_time,transaction_index,
                       proof_kind,confidence
                  FROM shadow_evidence_boundary_v1 WHERE wallet_address=?
            """, (wallet,)).fetchone()
            boundary = (None if boundary_row is None else
                        ReplayBoundaryV1(*boundary_row))
            rows = self._connection.execute("""
                SELECT signature.fact_json,evidence.signature AS hydrated
                  FROM shadow_evidence_wallet_signature_v1 membership
                  JOIN shadow_evidence_signature_v1 signature
                    ON signature.signature=membership.signature
             LEFT JOIN shadow_evidence_transaction_v1 evidence
                    ON evidence.signature=membership.signature
                 WHERE membership.wallet_address=?
            """, (wallet,)).fetchall()
            for row in rows:
                fact = _canonical_signature_fact(
                    json.loads(row["fact_json"]), self.commitment)
                if (row["hydrated"] is None and
                        _replay_admits(fact, boundary)):
                    missing += 1
        return {
            "wallets": scalar("SELECT COUNT(*) FROM shadow_evidence_cohort_v1"),
            "pages": scalar("SELECT COUNT(*) FROM shadow_evidence_page_v1"),
            "signatures": signatures,
            "evidence_captured": evidence,
            "evidence_missing": missing,
            "hydration_failures": scalar(
                "SELECT COUNT(*) FROM shadow_evidence_hydration_failure_v1"),
        } | self.snapshot_store.stats()

    def _replay_chronology(self, work_store, activity_store=None):
        if not isinstance(work_store, WalletRpcCatchupStoreV1):
            raise ValueError("wallet RPC work store required for chronology")
        connection = work_store._connection
        table_names = (
            "wallet_rpc_discovery_stream_v1",
            "wallet_rpc_generation_v1",
            "wallet_rpc_signature_v1",
            "wallet_rpc_generation_signature_v1",
            "wallet_rpc_discovery_page_v1",
            "wallet_rpc_boundary_proof_promotion_v1",
            "wallet_rpc_obligation_v1",
        )
        state = {}
        for table in table_names:
            rows = connection.execute(f"SELECT * FROM {table}").fetchall()
            state[table] = sorted(
                (dict(row) for row in rows), key=_encoded)

        response_by_digest = {}
        for row in self._connection.execute(
                "SELECT response_json FROM shadow_evidence_page_v1"):
            response = json.loads(row[0])
            items = tuple(WalletRpcDiscoveryPageItemV1(
                item["signature"], item["slot"], item.get("block_time"),
                item.get("transaction_index"), item.get("error"),
                item.get("memo"), item.get("confirmation_status"))
                for item in response)
            digest = work_store._response_page_digest(items)
            previous = response_by_digest.setdefault(digest, response)
            if previous != response:
                raise ShadowEvidenceContradictionError(
                    "page digest has contradictory archived responses")
        for row in state["wallet_rpc_discovery_page_v1"]:
            response = response_by_digest.get(row["response_ordered_digest"])
            if response is None or len(response) != row[
                    "response_signature_count"]:
                raise ShadowEvidenceContradictionError(
                    "durable discovery page lacks its exact archived response")
            row["response_items"] = response

        if activity_store is not None:
            observations = [{
                "wallet_address": row[0], "signature": row[1],
                "observed_at_utc": row[2],
            } for row in
                activity_store._connection.execute("""
                    SELECT wallet_address,signature,observed_at_utc
                      FROM wallet_activity_observation
                     ORDER BY wallet_address,signature
                """).fetchall()]
        else:
            earliest = {}
            for row in state["wallet_rpc_obligation_v1"]:
                if (row["kind"] != "ACTIVITY" or row["state"] != "DONE" or
                        row["completed_at_utc"] is None):
                    continue
                key = (row["wallet_address"], row["signature"])
                earliest[key] = min(
                    earliest.get(key, row["completed_at_utc"]),
                    row["completed_at_utc"])
            observations = [{
                "wallet_address": wallet,
                "signature": signature,
                "observed_at_utc": observed,
            } for (wallet, signature), observed in sorted(earliest.items())]
        state["wallet_rpc_activity_observation_time_v1"] = observations

        source_events = []
        for row in state["wallet_rpc_generation_v1"]:
            source_events.append((
                row["created_at_utc"], "GENERATION_OPENED",
                row["generation_id"], row))
            if row["sealed_at_utc"] is not None:
                source_events.append((
                    row["sealed_at_utc"], "GENERATION_SEALED",
                    row["generation_id"], row))
            if row["committed_at_utc"] is not None:
                source_events.append((
                    row["committed_at_utc"], "GENERATION_COMMITTED",
                    row["generation_id"], row))
        for row in state["wallet_rpc_discovery_page_v1"]:
            source_events.append((
                row["received_at_utc"], "PAGE_OBSERVED", row["page_id"],
                {key: value for key, value in row.items()
                 if key != "response_items"}))
        for row in state["wallet_rpc_boundary_proof_promotion_v1"]:
            source_events.append((
                row["promoted_at_utc"], "BOUNDARY_PROMOTED",
                row["promotion_id"], row))
        admission_times = {}
        for row in state["wallet_rpc_obligation_v1"]:
            key = (row["generation_id"], row["signature"])
            admission_times[key] = min(
                admission_times.get(key, row["discovered_at_utc"]),
                row["discovered_at_utc"])
        for row in state["wallet_rpc_generation_signature_v1"]:
            key = (row["generation_id"], row["signature"])
            source_events.append((
                admission_times[key], "SIGNATURE_ADMITTED",
                f"{row['generation_id']}:{row['signature']}", row))
        for row in self._connection.execute("""
                SELECT snapshot_digest,captured_at_utc
                  FROM shadow_evidence_work_snapshot_v1
              ORDER BY captured_at_utc,rowid
        """):
            source_events.append((
                row["captured_at_utc"], "WORK_SNAPSHOT_CAPTURED",
                row["snapshot_digest"], dict(row)))
        for row in self.snapshot_store.events():
            source_events.append((
                row["captured_at_utc"], "WORK_SNAPSHOT_CAPTURED",
                row["state_digest"], row))
        source_events.sort(key=lambda item: (
            item[0], item[1], item[2], _encoded(item[3])))
        events = tuple(ReplayChronologyEventV1.create(
            sequence, kind, observed_at, identity, payload)
            for sequence, (observed_at, kind, identity, payload)
            in enumerate(source_events))
        return ReplayChronologyV1.create(events=events, state=state)

    def export_replay_bundle(
            self, path, *, quote_policy, replay_time_utc=None,
            work_store=None, activity_store=None):
        if not isinstance(quote_policy, ReplayQuotePolicyV1):
            raise ValueError("validated replay quote policy required")
        chronology = (None if work_store is None else
                      self._replay_chronology(work_store, activity_store))
        observed_by_signature = {}
        if chronology is not None:
            for row in chronology.state[
                    "wallet_rpc_activity_observation_time_v1"]:
                observed_by_signature[row["signature"]] = min(
                    observed_by_signature.get(
                        row["signature"], row["observed_at_utc"]),
                    row["observed_at_utc"])
        histories, missing = [], []
        for wallet in self.wallets:
            boundary_row = self._connection.execute("""
                SELECT signature,slot,block_time,transaction_index,proof_kind,confidence
                  FROM shadow_evidence_boundary_v1 WHERE wallet_address=?
            """, (wallet,)).fetchone()
            boundary = (None if boundary_row is None else
                        ReplayBoundaryV1(*boundary_row))
            rows = self._connection.execute("""
                SELECT signature.fact_json,evidence.evidence_json
                  FROM shadow_evidence_wallet_signature_v1 membership
                  JOIN shadow_evidence_signature_v1 signature
                    ON signature.signature=membership.signature
             LEFT JOIN shadow_evidence_transaction_v1 evidence
                    ON evidence.signature=signature.signature
                 WHERE membership.wallet_address=?
                   AND (? IS NULL OR membership.signature<>?)
              ORDER BY signature.slot DESC,
                       COALESCE(json_extract(signature.fact_json,'$.transaction_index'),-1) DESC,
                       membership.signature
            """, (wallet,
                  None if boundary is None else boundary.signature,
                  None if boundary is None else boundary.signature)).fetchall()
            signatures = []
            admitted = []
            for row in rows:
                fact = _canonical_signature_fact(
                    json.loads(row["fact_json"]), self.commitment)
                if not _replay_admits(fact, boundary):
                    continue
                admitted.append((fact, row["evidence_json"]))
            for position, (fact, evidence_json) in enumerate(admitted):
                evidence = (None if evidence_json is None else
                            transaction_evidence_from_dict(
                                json.loads(evidence_json)))
                hydration_error = None if evidence is not None else "UNAVAILABLE"
                if hydration_error is not None:
                    missing.append(fact["signature"])
                signatures.append(ReplaySignatureV1(
                    fact["signature"], position, fact["slot"],
                    fact["block_time"], fact["transaction_index"],
                    fact["error"], fact["memo"], fact["confirmation_status"],
                    evidence, hydration_error,
                    observed_by_signature.get(fact["signature"])))
            histories.append(ReplayWalletHistoryV1(
                wallet, boundary, tuple(signatures)))
        self._connection.commit()
        source_hash = hashlib.sha256(self.path.read_bytes()).hexdigest()
        warnings = (() if not missing else
                    ("MISSING_INPUT:SOLANA_TRANSACTION_EVIDENCE",))
        bundle = WalletRpcReplayBundleV1.create(
            commitment=self.commitment,
            replay_time_utc=replay_time_utc or _utc_now(),
            quote_policy=quote_policy,
            wallets=tuple(histories),
            source=ReplaySourceV1(
                "LIVE_SHADOW_EVIDENCE_ARCHIVE", self.path.name, source_hash,
                f"wallets={len(histories)};signatures={sum(len(item.signatures) for item in histories)}"),
            warnings=warnings, chronology=chronology)
        write_replay_bundle(bundle, path)
        return bundle

    def close(self):
        self._connection.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
