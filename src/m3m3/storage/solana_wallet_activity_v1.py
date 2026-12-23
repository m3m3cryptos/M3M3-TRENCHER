"""Dedicated transactional SQLite storage for Solana wallet activity V1."""
from __future__ import annotations

import json
from pathlib import Path
import sqlite3

from m3m3.events.solana_wallet_activity_v1 import (
    SolanaWalletActivityCursorV1, SolanaWalletActivityObservationV1,
)
from m3m3.storage.database_identity_v1 import (
    DATABASE_IDENTITY_TABLE, ensure_database_identity,
)
from m3m3.storage.functional_effect_receipt_v1 import (
    FUNCTIONAL_EFFECT_RECEIPT_TABLE, FunctionalEffectReceiptStoreMixin,
    functional_effect_provenance,
)

_TABLES = {
    "wallet_activity_observation", "wallet_activity_cursor",
    DATABASE_IDENTITY_TABLE, FUNCTIONAL_EFFECT_RECEIPT_TABLE,
}


class SolanaWalletActivityStoreV1(FunctionalEffectReceiptStoreMixin):
    """Own an isolated database; observations are append-only."""

    def __init__(self, path: str | Path):
        path = Path(path) if str(path) != ":memory:" else path
        if isinstance(path, Path):
            path.parent.mkdir(parents=True, exist_ok=True)
        self._connection = sqlite3.connect(str(path))
        try:
            existing = {row[0] for row in self._connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'")}
            if existing - _TABLES:
                raise ValueError("wallet activity requires a dedicated database")
            self._connection.executescript("""
                CREATE TABLE IF NOT EXISTS wallet_activity_observation (
                    observation_id TEXT PRIMARY KEY,
                    chain TEXT NOT NULL,
                    wallet_address TEXT NOT NULL,
                    signature TEXT NOT NULL,
                    slot INTEGER NOT NULL,
                    commitment TEXT NOT NULL,
                    observed_at_utc TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    UNIQUE(chain, wallet_address, signature)
                );
                CREATE INDEX IF NOT EXISTS wa_observation_order
                    ON wallet_activity_observation(chain, wallet_address, slot, signature);
                CREATE TABLE IF NOT EXISTS wallet_activity_cursor (
                    chain TEXT NOT NULL,
                    wallet_address TEXT NOT NULL,
                    commitment TEXT NOT NULL,
                    newest_seen_signature TEXT NOT NULL,
                    newest_seen_slot INTEGER NOT NULL,
                    updated_at_utc TEXT NOT NULL,
                    schema_version TEXT NOT NULL,
                    PRIMARY KEY(chain, wallet_address, commitment)
                );
                CREATE TRIGGER IF NOT EXISTS wa_observation_no_update
                    BEFORE UPDATE ON wallet_activity_observation BEGIN
                    SELECT RAISE(ABORT, 'wallet activity observations are append-only'); END;
                CREATE TRIGGER IF NOT EXISTS wa_observation_no_delete
                    BEFORE DELETE ON wallet_activity_observation BEGIN
                    SELECT RAISE(ABORT, 'wallet activity observations are append-only'); END;
            """)
            self.database_identity = ensure_database_identity(
                self._connection, role="activity")
            self._initialize_functional_effect_receipts()
        except Exception:
            self._connection.close()
            raise

    @staticmethod
    def _payload(observation):
        return json.dumps(observation.to_dict(), sort_keys=True, separators=(",", ":"))

    def get_cursor(self, *, chain, wallet_address, commitment):
        row = self._connection.execute("""
            SELECT wallet_address, newest_seen_signature, newest_seen_slot,
                   commitment, updated_at_utc, chain, schema_version
              FROM wallet_activity_cursor
             WHERE chain=? AND wallet_address=? AND commitment=?
        """, (chain, wallet_address, commitment)).fetchone()
        return None if row is None else SolanaWalletActivityCursorV1(*row)

    def has_observation(self, *, chain, wallet_address, signature):
        return self._connection.execute("""
            SELECT 1 FROM wallet_activity_observation
             WHERE chain=? AND wallet_address=? AND signature=?
        """, (chain, wallet_address, signature)).fetchone() is not None

    def get_observation(self, *, chain, wallet_address, signature):
        row = self._connection.execute("""
            SELECT payload_json FROM wallet_activity_observation
             WHERE chain=? AND wallet_address=? AND signature=?
        """, (chain, wallet_address, signature)).fetchone()
        return (None if row is None else
                SolanaWalletActivityObservationV1.from_dict(json.loads(row[0])))

    def _append_observation(self, item):
        payload = self._payload(item)
        provenance = functional_effect_provenance(
            source_chain=item.chain, source_signature=item.signature,
            source_wallets=(item.wallet_address,))
        existing = self._connection.execute("""
            SELECT payload_json FROM wallet_activity_observation
             WHERE observation_id=? OR
                   (chain=? AND wallet_address=? AND signature=?)
        """, (item.observation_id, item.chain, item.wallet_address,
              item.signature)).fetchone()
        if existing is not None:
            if existing[0] != payload:
                raise sqlite3.IntegrityError(
                    "conflicting wallet activity observation identity")
            self._record_functional_effect(
                "ACTIVITY_OBSERVATION", item.observation_id, payload,
                created_at_utc=item.observed_at_utc,
                provenance=provenance)
            return False
        self._connection.execute("""
            INSERT INTO wallet_activity_observation
            (observation_id, chain, wallet_address, signature, slot,
             commitment, observed_at_utc, payload_json)
            VALUES (?,?,?,?,?,?,?,?)
        """, (item.observation_id, item.chain, item.wallet_address,
              item.signature, item.slot, item.commitment,
              item.observed_at_utc, payload))
        self._record_functional_effect(
            "ACTIVITY_OBSERVATION", item.observation_id, payload,
            created_at_utc=item.observed_at_utc,
            provenance=provenance)
        return True

    def append_batch_and_advance(self, observations, cursor):
        observations = tuple(observations)
        if not isinstance(cursor, SolanaWalletActivityCursorV1):
            raise ValueError("validated activity cursor required")
        if any(not isinstance(item, SolanaWalletActivityObservationV1)
               for item in observations):
            raise ValueError("validated activity observations required")
        if any(item.chain != cursor.chain or item.wallet_address != cursor.wallet_address
               or item.commitment != cursor.commitment for item in observations):
            raise ValueError("observation batch contradicts cursor scope")
        with self._connection:
            for item in observations:
                self._append_observation(item)
            self._connection.execute("""
                INSERT INTO wallet_activity_cursor
                (chain, wallet_address, commitment, newest_seen_signature,
                 newest_seen_slot, updated_at_utc, schema_version)
                VALUES (?,?,?,?,?,?,?)
                ON CONFLICT(chain, wallet_address, commitment) DO UPDATE SET
                    newest_seen_signature=excluded.newest_seen_signature,
                    newest_seen_slot=excluded.newest_seen_slot,
                    updated_at_utc=excluded.updated_at_utc,
                    schema_version=excluded.schema_version
            """, (cursor.chain, cursor.wallet_address, cursor.commitment,
                  cursor.newest_seen_signature, cursor.newest_seen_slot,
                  cursor.updated_at_utc, cursor.schema_version))

    def append_observations(self, observations):
        """Persist an idempotent bootstrap page without advancing its cursor."""
        observations = tuple(observations)
        if any(not isinstance(item, SolanaWalletActivityObservationV1)
               for item in observations):
            raise ValueError("validated activity observations required")
        with self._connection:
            for item in observations:
                self._append_observation(item)

    def list_observations(self, *, chain, wallet_address):
        rows = self._connection.execute("""
            SELECT payload_json FROM wallet_activity_observation
             WHERE chain=? AND wallet_address=? ORDER BY slot, rowid
        """, (chain, wallet_address))
        return [SolanaWalletActivityObservationV1.from_dict(json.loads(row[0])) for row in rows]

    def count_observations(self, *, chain, wallet_address):
        return self._connection.execute("""
            SELECT COUNT(*) FROM wallet_activity_observation
             WHERE chain=? AND wallet_address=?
        """, (chain, wallet_address)).fetchone()[0]

    def close(self):
        self._connection.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
