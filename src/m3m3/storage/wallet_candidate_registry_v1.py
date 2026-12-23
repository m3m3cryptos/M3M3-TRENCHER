"""Persistent chain-agnostic registry of wallet candidates and their sources."""
from __future__ import annotations

import json
from pathlib import Path
import sqlite3

from m3m3.events.wallet_candidate_registry_v1 import (
    WalletCandidateSourceV1, WalletCandidateV1,
)

_TABLES = {"wallet_candidate", "wallet_candidate_source"}


class WalletCandidateRegistryStoreV1:
    def __init__(self, path):
        path = Path(path) if str(path) != ":memory:" else path
        if isinstance(path, Path):
            path.parent.mkdir(parents=True, exist_ok=True)
        self._connection = sqlite3.connect(str(path))
        self._connection.row_factory = sqlite3.Row
        try:
            existing = {row[0] for row in self._connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'")}
            if existing - _TABLES:
                raise ValueError("wallet candidate registry requires a dedicated database")
            self._connection.executescript("""
                CREATE TABLE IF NOT EXISTS wallet_candidate(
                    chain TEXT NOT NULL,
                    wallet_address TEXT NOT NULL,
                    enabled INTEGER NOT NULL,
                    first_seen_at_utc TEXT NOT NULL,
                    last_seen_at_utc TEXT NOT NULL,
                    latest_source_type TEXT NOT NULL,
                    latest_source_id TEXT NOT NULL,
                    latest_observation_reason TEXT NOT NULL,
                    latest_source_event_id TEXT NOT NULL,
                    PRIMARY KEY(chain,wallet_address)
                );
                CREATE INDEX IF NOT EXISTS wcr_enabled_chain
                    ON wallet_candidate(enabled,chain,wallet_address);

                CREATE TABLE IF NOT EXISTS wallet_candidate_source(
                    source_event_id TEXT PRIMARY KEY,
                    chain TEXT NOT NULL,
                    wallet_address TEXT NOT NULL,
                    source_type TEXT NOT NULL,
                    source_id TEXT NOT NULL,
                    discovered_at_utc TEXT NOT NULL,
                    payload_json TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS wcr_source_wallet_time
                    ON wallet_candidate_source(
                        chain,wallet_address,discovered_at_utc,source_event_id);
                CREATE INDEX IF NOT EXISTS wcr_source_type
                    ON wallet_candidate_source(source_type,source_id);
            """)
            self._connection.commit()
        except Exception:
            self._connection.close()
            raise

    @staticmethod
    def _source_payload(source):
        return json.dumps(source.to_dict(), sort_keys=True, separators=(",", ":"))

    def register(self, source, *, enabled_on_first_seen=True):
        if not isinstance(source, WalletCandidateSourceV1):
            raise ValueError("validated wallet candidate source required")
        if type(enabled_on_first_seen) is not bool:
            raise ValueError("enabled_on_first_seen must be boolean")
        payload = self._source_payload(source)
        with self._connection:
            existing_source = self._connection.execute(
                "SELECT payload_json FROM wallet_candidate_source WHERE source_event_id=?",
                (source.source_event_id,)).fetchone()
            if existing_source is not None:
                if existing_source["payload_json"] != payload:
                    raise sqlite3.IntegrityError("conflicting wallet candidate source identity")
            else:
                self._connection.execute("""
                    INSERT INTO wallet_candidate_source(
                        source_event_id,chain,wallet_address,source_type,source_id,
                        discovered_at_utc,payload_json)
                    VALUES(?,?,?,?,?,?,?)
                """, (
                    source.source_event_id, source.chain, source.wallet_address,
                    source.source_type, source.source_id, source.discovered_at_utc,
                    payload,
                ))

            candidate = self._connection.execute("""
                SELECT * FROM wallet_candidate
                WHERE chain=? AND wallet_address=?
            """, (source.chain, source.wallet_address)).fetchone()
            if candidate is None:
                self._connection.execute("""
                    INSERT INTO wallet_candidate(
                        chain,wallet_address,enabled,first_seen_at_utc,last_seen_at_utc,
                        latest_source_type,latest_source_id,latest_observation_reason,
                        latest_source_event_id)
                    VALUES(?,?,?,?,?,?,?,?,?)
                """, (
                    source.chain, source.wallet_address, int(enabled_on_first_seen),
                    source.discovered_at_utc, source.discovered_at_utc,
                    source.source_type, source.source_id, source.observation_reason,
                    source.source_event_id,
                ))
            else:
                first_seen = min(candidate["first_seen_at_utc"], source.discovered_at_utc)
                latest_key = (
                    candidate["last_seen_at_utc"], candidate["latest_source_event_id"])
                source_key = (source.discovered_at_utc, source.source_event_id)
                if source_key >= latest_key:
                    latest = (
                        source.source_type, source.source_id,
                        source.observation_reason, source.source_event_id,
                    )
                else:
                    latest = (
                        candidate["latest_source_type"], candidate["latest_source_id"],
                        candidate["latest_observation_reason"],
                        candidate["latest_source_event_id"],
                    )
                self._connection.execute("""
                    UPDATE wallet_candidate SET
                        first_seen_at_utc=?,
                        last_seen_at_utc=?,
                        latest_source_type=?,
                        latest_source_id=?,
                        latest_observation_reason=?,
                        latest_source_event_id=?
                    WHERE chain=? AND wallet_address=?
                """, (
                    first_seen, max(candidate["last_seen_at_utc"], source.discovered_at_utc),
                    *latest, source.chain, source.wallet_address,
                ))
        return self.get_candidate(source.chain, source.wallet_address)

    def set_enabled(self, chain, wallet_address, enabled):
        if type(enabled) is not bool:
            raise ValueError("enabled must be boolean")
        with self._connection:
            cursor = self._connection.execute("""
                UPDATE wallet_candidate SET enabled=?
                WHERE chain=? AND wallet_address=?
            """, (int(enabled), chain, wallet_address))
            if cursor.rowcount != 1:
                raise ValueError("wallet candidate is not registered")
        return self.get_candidate(chain, wallet_address)

    def get_candidate(self, chain, wallet_address):
        rows = self.list_candidates(chain=chain, wallet=wallet_address)
        return None if not rows else rows[0]

    def list_candidates(self, *, chain=None, wallet=None, enabled=None):
        if enabled is not None and type(enabled) is not bool:
            raise ValueError("enabled filter must be boolean or None")
        clauses, parameters = [], []
        if chain is not None:
            clauses.append("c.chain=?"); parameters.append(chain)
        if wallet is not None:
            clauses.append("c.wallet_address=?"); parameters.append(wallet)
        if enabled is not None:
            clauses.append("c.enabled=?"); parameters.append(int(enabled))
        sql = """
            SELECT c.*,
                   (SELECT COUNT(*) FROM wallet_candidate_source s
                    WHERE s.chain=c.chain AND s.wallet_address=c.wallet_address)
                       AS source_count
            FROM wallet_candidate c
        """
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY c.chain,c.wallet_address"
        result = []
        for row in self._connection.execute(sql, parameters):
            result.append(WalletCandidateV1(
                chain=row["chain"],
                wallet_address=row["wallet_address"],
                enabled=bool(row["enabled"]),
                first_seen_at_utc=row["first_seen_at_utc"],
                last_seen_at_utc=row["last_seen_at_utc"],
                source_count=row["source_count"],
                latest_source_type=row["latest_source_type"],
                latest_source_id=row["latest_source_id"],
                latest_observation_reason=row["latest_observation_reason"],
            ))
        return tuple(result)

    def list_sources(self, *, chain=None, wallet=None, source_type=None):
        clauses, parameters = [], []
        for column, value in (
                ("chain", chain), ("wallet_address", wallet),
                ("source_type", source_type)):
            if value is not None:
                clauses.append(f"{column}=?"); parameters.append(value)
        sql = "SELECT payload_json FROM wallet_candidate_source"
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY discovered_at_utc,source_event_id"
        return tuple(WalletCandidateSourceV1.from_dict(json.loads(row[0]))
                     for row in self._connection.execute(sql, parameters))

    def active_wallets(self, *, chain):
        return tuple(row.wallet_address for row in self.list_candidates(
            chain=chain, enabled=True))

    def summary(self):
        row = self._connection.execute("""
            SELECT COUNT(*) AS candidates,
                   SUM(CASE WHEN enabled=1 THEN 1 ELSE 0 END) AS enabled
            FROM wallet_candidate
        """).fetchone()
        sources = self._connection.execute(
            "SELECT COUNT(*) FROM wallet_candidate_source").fetchone()[0]
        return {
            "candidates": row["candidates"],
            "enabled": 0 if row["enabled"] is None else row["enabled"],
            "disabled": row["candidates"] - (0 if row["enabled"] is None else row["enabled"]),
            "source_observations": sources,
        }

    def close(self):
        self._connection.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
