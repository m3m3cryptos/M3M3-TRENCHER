"""Dedicated append-only wallet event store. No application DB defaults."""
from __future__ import annotations

import json
from pathlib import Path
import sqlite3

from m3m3.events.wallet_v1 import CanonicalWalletEventV1, evidence_hash, utc_timestamp

_TABLES = {"wallet_event_v1_evidence", "wallet_event_v1_events"}


class WalletEventStoreV1:
    """Own a separate SQLite file; refuse databases containing other tables.

    Duplicate identities raise IntegrityError, including conflicting source
    observations. V1 never overwrites evidence or silently chooses a provider.
    """

    def __init__(self, path: str | Path):
        self._connection = sqlite3.connect(str(path))
        try:
            existing = {r[0] for r in self._connection.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            if existing - _TABLES:
                raise ValueError("wallet events require a dedicated database")
            self._connection.execute("PRAGMA foreign_keys=ON")
            self._connection.executescript("""
                CREATE TABLE IF NOT EXISTS wallet_event_v1_evidence (
                    raw_hash TEXT PRIMARY KEY, raw_bytes BLOB NOT NULL
                );
                CREATE TABLE IF NOT EXISTS wallet_event_v1_events (
                    event_id TEXT PRIMARY KEY, chain TEXT NOT NULL, tx_hash TEXT NOT NULL,
                    wallet TEXT NOT NULL, token TEXT NOT NULL, timestamp TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    raw_hash TEXT NOT NULL REFERENCES wallet_event_v1_evidence(raw_hash)
                );
                CREATE INDEX IF NOT EXISTS we1_wallet_time ON wallet_event_v1_events(wallet, timestamp);
                CREATE INDEX IF NOT EXISTS we1_token_time ON wallet_event_v1_events(token, timestamp);
                CREATE INDEX IF NOT EXISTS we1_time ON wallet_event_v1_events(timestamp);
                CREATE INDEX IF NOT EXISTS we1_wallet_token_time ON wallet_event_v1_events(wallet, token, timestamp);
                CREATE INDEX IF NOT EXISTS we1_tx ON wallet_event_v1_events(tx_hash);
                CREATE INDEX IF NOT EXISTS we1_chain_time ON wallet_event_v1_events(chain, timestamp);
                CREATE TRIGGER IF NOT EXISTS we1_no_replace BEFORE INSERT ON wallet_event_v1_events
                    WHEN EXISTS (SELECT 1 FROM wallet_event_v1_events WHERE event_id=NEW.event_id)
                    BEGIN SELECT RAISE(ABORT, 'duplicate wallet event identity'); END;
                CREATE TRIGGER IF NOT EXISTS we1_evidence_no_replace BEFORE INSERT ON wallet_event_v1_evidence
                    WHEN EXISTS (SELECT 1 FROM wallet_event_v1_evidence
                                 WHERE raw_hash=NEW.raw_hash AND raw_bytes!=NEW.raw_bytes)
                    BEGIN SELECT RAISE(ABORT, 'conflicting raw evidence'); END;
            """)
            for table in sorted(_TABLES):
                for operation in ("UPDATE", "DELETE"):
                    self._connection.execute(f"""CREATE TRIGGER IF NOT EXISTS {table}_{operation.lower()}
                        BEFORE {operation} ON {table} BEGIN
                        SELECT RAISE(ABORT, 'wallet event storage is append-only'); END""")
            self._connection.commit()
        except Exception:
            self._connection.close()
            raise

    def append(self, event: CanonicalWalletEventV1, raw: bytes) -> str:
        if not isinstance(raw, bytes) or evidence_hash(raw) != event.raw_evidence_hash:
            raise ValueError("raw evidence does not match event hash")
        with self._connection:
            self._connection.execute(
                "INSERT OR IGNORE INTO wallet_event_v1_evidence VALUES (?,?)", (event.raw_evidence_hash, raw))
            self._connection.execute(
                "INSERT INTO wallet_event_v1_events VALUES (?,?,?,?,?,?,?,?)",
                (event.event_id, event.chain, event.tx_hash, event.wallet_address, event.token_address,
                 event.block_timestamp_utc, json.dumps(event.to_dict(), sort_keys=True), event.raw_evidence_hash))
        return event.event_id

    def query(self, *, chain: str | None = None, wallet: str | None = None,
              token: str | None = None, tx_hash: str | None = None,
              start: str | None = None, end: str | None = None) -> list[CanonicalWalletEventV1]:
        """Inclusive start, exclusive end; stable event-time/event-id ordering."""
        clauses, params = [], []
        for column, value in (("chain", chain), ("wallet", wallet), ("token", token), ("tx_hash", tx_hash)):
            if value is not None:
                clauses.append(f"{column}=?")
                params.append(value)
        for operator, value in ((">=", start), ("<", end)):
            if value is not None:
                clauses.append(f"timestamp{operator}?")
                params.append(utc_timestamp(value))
        sql = "SELECT payload FROM wallet_event_v1_events"
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        return [CanonicalWalletEventV1.from_dict(json.loads(row[0])) for row in self._connection.execute(
            sql + " ORDER BY timestamp, event_id", params)]

    def raw_evidence(self, raw_hash: str) -> bytes | None:
        row = self._connection.execute(
            "SELECT raw_bytes FROM wallet_event_v1_evidence WHERE raw_hash=?", (raw_hash,)).fetchone()
        return bytes(row[0]) if row else None

    def close(self) -> None:
        self._connection.close()

    def __enter__(self) -> WalletEventStoreV1:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()
