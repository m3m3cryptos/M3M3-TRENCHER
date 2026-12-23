"""Dedicated append-only SQLite store for chain-agnostic canonical trades."""
from __future__ import annotations

import json
from pathlib import Path
import sqlite3

from m3m3.events.canonical_trade_v1 import CanonicalWalletTradeV1
from m3m3.events.wallet_v1 import utc_timestamp
from m3m3.storage.database_identity_v1 import (
    DATABASE_IDENTITY_TABLE, ensure_database_identity,
)
from m3m3.storage.functional_effect_receipt_v1 import (
    FUNCTIONAL_EFFECT_RECEIPT_TABLE, FunctionalEffectReceiptStoreMixin,
    functional_effect_provenance,
)

_TABLES = {
    "canonical_wallet_trade", DATABASE_IDENTITY_TABLE,
    FUNCTIONAL_EFFECT_RECEIPT_TABLE,
}


class CanonicalWalletTradeStoreV1(FunctionalEffectReceiptStoreMixin):
    def __init__(self, path: str | Path):
        path = Path(path) if str(path) != ":memory:" else path
        if isinstance(path, Path):
            path.parent.mkdir(parents=True, exist_ok=True)
        self._connection = sqlite3.connect(str(path))
        try:
            existing = {row[0] for row in self._connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'")}
            if existing - _TABLES:
                raise ValueError("canonical trades require a dedicated database")
            self._connection.executescript("""
                CREATE TABLE IF NOT EXISTS canonical_wallet_trade (
                    event_id TEXT PRIMARY KEY,
                    chain TEXT NOT NULL,
                    tx_hash TEXT NOT NULL,
                    wallet_address TEXT NOT NULL,
                    block_timestamp_utc TEXT NOT NULL,
                    trade_type TEXT NOT NULL,
                    target_kind TEXT NOT NULL,
                    target_identifier TEXT,
                    payload_json TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS cwt_wallet_time
                    ON canonical_wallet_trade(wallet_address, block_timestamp_utc, event_id);
                CREATE INDEX IF NOT EXISTS cwt_target_time
                    ON canonical_wallet_trade(target_kind, target_identifier, block_timestamp_utc);
                CREATE INDEX IF NOT EXISTS cwt_chain_time
                    ON canonical_wallet_trade(chain, block_timestamp_utc, event_id);
                CREATE INDEX IF NOT EXISTS cwt_tx ON canonical_wallet_trade(tx_hash);
                CREATE INDEX IF NOT EXISTS cwt_type_time
                    ON canonical_wallet_trade(trade_type, block_timestamp_utc, event_id);
                CREATE TRIGGER IF NOT EXISTS cwt_no_update
                    BEFORE UPDATE ON canonical_wallet_trade BEGIN
                    SELECT RAISE(ABORT, 'canonical trade storage is append-only'); END;
                CREATE TRIGGER IF NOT EXISTS cwt_no_delete
                    BEFORE DELETE ON canonical_wallet_trade BEGIN
                    SELECT RAISE(ABORT, 'canonical trade storage is append-only'); END;
            """)
            self.database_identity = ensure_database_identity(
                self._connection, role="trades")
            self._initialize_functional_effect_receipts()
        except Exception:
            self._connection.close()
            raise

    @staticmethod
    def _payload(trade):
        return json.dumps(trade.to_dict(), sort_keys=True, separators=(",", ":"))

    def append(self, trade):
        if not isinstance(trade, CanonicalWalletTradeV1):
            raise ValueError("validated canonical wallet trade required")
        payload = self._payload(trade)
        provenance = functional_effect_provenance(
            source_chain=trade.chain, source_signature=trade.tx_hash,
            source_wallets=(trade.wallet_address,))
        with self._connection:
            existing = self._connection.execute(
                "SELECT payload_json FROM canonical_wallet_trade WHERE event_id=?",
                (trade.event_id,)).fetchone()
            if existing is not None:
                if existing[0] != payload:
                    raise sqlite3.IntegrityError("conflicting canonical trade identity")
                self._record_functional_effect(
                    "CANONICAL_TRADE", trade.event_id, payload,
                    created_at_utc=trade.block_timestamp_utc,
                    provenance=provenance)
                return trade.event_id
            self._connection.execute("""
                INSERT INTO canonical_wallet_trade
                (event_id, chain, tx_hash, wallet_address, block_timestamp_utc,
                 trade_type, target_kind, target_identifier, payload_json)
                VALUES (?,?,?,?,?,?,?,?,?)
            """, (trade.event_id, trade.chain, trade.tx_hash, trade.wallet_address,
                  trade.block_timestamp_utc, trade.trade_type,
                  trade.target.asset.kind, trade.target.asset.identifier, payload))
            self._record_functional_effect(
                "CANONICAL_TRADE", trade.event_id, payload,
                created_at_utc=trade.block_timestamp_utc,
                provenance=provenance)
        return trade.event_id

    def query(self, *, wallet=None, target_kind=None, target_identifier=None,
              chain=None, start=None, end=None, tx_hash=None, trade_type=None):
        clauses, parameters = [], []
        for column, value in (
                ("wallet_address", wallet), ("target_kind", target_kind),
                ("target_identifier", target_identifier), ("chain", chain),
                ("tx_hash", tx_hash), ("trade_type", trade_type)):
            if value is not None:
                clauses.append(f"{column}=?")
                parameters.append(value)
        if start is not None:
            clauses.append("block_timestamp_utc>=?")
            parameters.append(utc_timestamp(start))
        if end is not None:
            clauses.append("block_timestamp_utc<?")
            parameters.append(utc_timestamp(end))
        sql = "SELECT payload_json FROM canonical_wallet_trade"
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY block_timestamp_utc, event_id"
        return [CanonicalWalletTradeV1.from_dict(json.loads(row[0]))
                for row in self._connection.execute(sql, parameters)]

    def count(self):
        return self._connection.execute(
            "SELECT COUNT(*) FROM canonical_wallet_trade").fetchone()[0]

    def close(self):
        self._connection.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
