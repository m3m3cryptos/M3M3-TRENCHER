"""Dedicated append-only SQLite storage for canonical wallet asset transfers."""
from __future__ import annotations

import json
from pathlib import Path
import sqlite3

from m3m3.events.downstream_token_flow_v1 import CanonicalWalletAssetTransferV1
from m3m3.events.wallet_v1 import utc_timestamp
from m3m3.storage.database_identity_v1 import (
    DATABASE_IDENTITY_TABLE, ensure_database_identity,
)
from m3m3.storage.functional_effect_receipt_v1 import (
    FUNCTIONAL_EFFECT_RECEIPT_TABLE, FunctionalEffectReceiptStoreMixin,
    functional_effect_provenance,
)

_TABLES = {
    "canonical_wallet_asset_transfer", DATABASE_IDENTITY_TABLE,
    FUNCTIONAL_EFFECT_RECEIPT_TABLE,
}


class CanonicalWalletAssetTransferStoreV1(FunctionalEffectReceiptStoreMixin):
    def __init__(self, path):
        path = Path(path) if str(path) != ":memory:" else path
        if isinstance(path, Path):
            path.parent.mkdir(parents=True, exist_ok=True)
        self._connection = sqlite3.connect(str(path))
        try:
            existing = {row[0] for row in self._connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'")}
            if existing - _TABLES:
                raise ValueError("canonical transfers require a dedicated database")
            self._connection.executescript("""
                CREATE TABLE IF NOT EXISTS canonical_wallet_asset_transfer (
                    transfer_id TEXT PRIMARY KEY,
                    chain TEXT NOT NULL,
                    tx_hash TEXT NOT NULL,
                    block_timestamp_utc TEXT NOT NULL,
                    asset_kind TEXT NOT NULL,
                    asset_identifier TEXT,
                    source_wallet TEXT NOT NULL,
                    destination_wallet TEXT NOT NULL,
                    payload_json TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS cwat_source_time
                    ON canonical_wallet_asset_transfer(source_wallet,block_timestamp_utc,transfer_id);
                CREATE INDEX IF NOT EXISTS cwat_destination_time
                    ON canonical_wallet_asset_transfer(destination_wallet,block_timestamp_utc,transfer_id);
                CREATE INDEX IF NOT EXISTS cwat_asset_time
                    ON canonical_wallet_asset_transfer(asset_kind,asset_identifier,block_timestamp_utc);
                CREATE INDEX IF NOT EXISTS cwat_tx
                    ON canonical_wallet_asset_transfer(tx_hash);
                CREATE TRIGGER IF NOT EXISTS cwat_no_update
                    BEFORE UPDATE ON canonical_wallet_asset_transfer BEGIN
                    SELECT RAISE(ABORT,'canonical transfer storage is append-only'); END;
                CREATE TRIGGER IF NOT EXISTS cwat_no_delete
                    BEFORE DELETE ON canonical_wallet_asset_transfer BEGIN
                    SELECT RAISE(ABORT,'canonical transfer storage is append-only'); END;
            """)
            self.database_identity = ensure_database_identity(
                self._connection, role="transfers")
            self._initialize_functional_effect_receipts()
        except Exception:
            self._connection.close()
            raise

    @staticmethod
    def _payload(transfer):
        return json.dumps(transfer.to_dict(), sort_keys=True, separators=(",", ":"))

    def append(self, transfer):
        if not isinstance(transfer, CanonicalWalletAssetTransferV1):
            raise ValueError("validated canonical wallet asset transfer required")
        payload = self._payload(transfer)
        provenance = functional_effect_provenance(
            source_chain=transfer.chain, source_signature=transfer.tx_hash,
            source_wallets=(transfer.source_wallet,
                            transfer.destination_wallet))
        with self._connection:
            existing = self._connection.execute(
                "SELECT payload_json FROM canonical_wallet_asset_transfer WHERE transfer_id=?",
                (transfer.transfer_id,)).fetchone()
            if existing is not None:
                if existing[0] != payload:
                    raise sqlite3.IntegrityError("conflicting canonical transfer identity")
                self._record_functional_effect(
                    "CANONICAL_TRANSFER", transfer.transfer_id, payload,
                    created_at_utc=transfer.block_timestamp_utc,
                    provenance=provenance)
                return transfer.transfer_id
            self._connection.execute("""
                INSERT INTO canonical_wallet_asset_transfer
                (transfer_id,chain,tx_hash,block_timestamp_utc,asset_kind,asset_identifier,
                 source_wallet,destination_wallet,payload_json)
                VALUES(?,?,?,?,?,?,?,?,?)
            """, (transfer.transfer_id, transfer.chain, transfer.tx_hash,
                  transfer.block_timestamp_utc, transfer.asset.kind,
                  transfer.asset.identifier, transfer.source_wallet,
                  transfer.destination_wallet, payload))
            self._record_functional_effect(
                "CANONICAL_TRANSFER", transfer.transfer_id, payload,
                created_at_utc=transfer.block_timestamp_utc,
                provenance=provenance)
        return transfer.transfer_id

    def query(self, *, source_wallet=None, destination_wallet=None, asset_kind=None,
              asset_identifier=None, tx_hash=None, chain=None, start=None, end=None):
        clauses, parameters = [], []
        for column, value in (
                ("source_wallet", source_wallet), ("destination_wallet", destination_wallet),
                ("asset_kind", asset_kind), ("asset_identifier", asset_identifier),
                ("tx_hash", tx_hash), ("chain", chain)):
            if value is not None:
                clauses.append(f"{column}=?")
                parameters.append(value)
        if start is not None:
            clauses.append("block_timestamp_utc>=?")
            parameters.append(utc_timestamp(start))
        if end is not None:
            clauses.append("block_timestamp_utc<?")
            parameters.append(utc_timestamp(end))
        sql = "SELECT payload_json FROM canonical_wallet_asset_transfer"
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY block_timestamp_utc,transfer_id"
        return [CanonicalWalletAssetTransferV1.from_dict(json.loads(row[0]))
                for row in self._connection.execute(sql, parameters)]

    def count(self):
        return self._connection.execute(
            "SELECT COUNT(*) FROM canonical_wallet_asset_transfer").fetchone()[0]

    def close(self):
        self._connection.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
