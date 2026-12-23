"""Restart-safe isolated SQLite registry for targeted market watches."""
from __future__ import annotations

import json
from pathlib import Path
import sqlite3

from m3m3.events.canonical_trade_v1 import CanonicalAssetReferenceV1
from m3m3.events.targeted_market_watch_v1 import (
    TargetedMarketWatchAttemptV1, TargetedMarketWatchTriggerV1,
    TargetedMarketWatchV1,
)
from m3m3.events.wallet_v1 import utc_timestamp
from m3m3.market_watch.errors import MarketWatchCapacityError
from m3m3.storage.database_identity_v1 import (
    DATABASE_IDENTITY_TABLE, ensure_database_identity,
)
from m3m3.storage.functional_effect_receipt_v1 import (
    FUNCTIONAL_EFFECT_RECEIPT_TABLE, FunctionalEffectReceiptStoreMixin,
    FunctionalEffectProvenanceV1,
)

_TABLES = {
    "targeted_market_watch", "targeted_market_watch_trigger",
    "targeted_market_watch_attempt", DATABASE_IDENTITY_TABLE,
    FUNCTIONAL_EFFECT_RECEIPT_TABLE,
}


class TargetedMarketWatchStoreV1(FunctionalEffectReceiptStoreMixin):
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
                raise ValueError("targeted watches require a dedicated database")
            self._connection.executescript("""
                CREATE TABLE IF NOT EXISTS targeted_market_watch (
                    watch_id TEXT PRIMARY KEY, chain TEXT NOT NULL,
                    asset_kind TEXT NOT NULL, asset_identifier TEXT,
                    state TEXT NOT NULL, next_due_at_utc TEXT NOT NULL,
                    expires_at_utc TEXT NOT NULL, payload_json TEXT NOT NULL
                );
                CREATE UNIQUE INDEX IF NOT EXISTS tmw_asset
                    ON targeted_market_watch(chain,asset_kind,COALESCE(asset_identifier,''));
                CREATE INDEX IF NOT EXISTS tmw_due
                    ON targeted_market_watch(state,next_due_at_utc,watch_id);
                CREATE TABLE IF NOT EXISTS targeted_market_watch_trigger (
                    watch_trigger_id TEXT PRIMARY KEY, watch_id TEXT NOT NULL,
                    trigger_type TEXT NOT NULL, trigger_id TEXT NOT NULL,
                    registered_at_utc TEXT NOT NULL, payload_json TEXT NOT NULL,
                    FOREIGN KEY(watch_id) REFERENCES targeted_market_watch(watch_id)
                );
                CREATE TABLE IF NOT EXISTS targeted_market_watch_attempt (
                    attempt_id TEXT PRIMARY KEY, watch_id TEXT NOT NULL,
                    due_at_utc TEXT NOT NULL, attempted_at_utc TEXT NOT NULL,
                    status TEXT NOT NULL, resulting_shadow_observation_id TEXT,
                    reason_code TEXT, payload_json TEXT NOT NULL,
                    FOREIGN KEY(watch_id) REFERENCES targeted_market_watch(watch_id)
                );
                CREATE INDEX IF NOT EXISTS tmwa_watch_time
                    ON targeted_market_watch_attempt(watch_id,attempted_at_utc,attempt_id);
            """)
            self.database_identity = ensure_database_identity(
                self._connection, role="market_watch")
            self._initialize_functional_effect_receipts()
        except Exception:
            self._connection.close()
            raise

    @staticmethod
    def _json(value):
        return json.dumps(value, sort_keys=True, separators=(",", ":"))

    def _save_watch(self, watch):
        payload = self._json(watch.to_dict())
        self._connection.execute("""
            INSERT INTO targeted_market_watch
            (watch_id,chain,asset_kind,asset_identifier,state,next_due_at_utc,expires_at_utc,payload_json)
            VALUES(?,?,?,?,?,?,?,?)
            ON CONFLICT(watch_id) DO UPDATE SET
              state=excluded.state,next_due_at_utc=excluded.next_due_at_utc,
              expires_at_utc=excluded.expires_at_utc,payload_json=excluded.payload_json
        """, (watch.watch_id, watch.chain, watch.asset.kind, watch.asset.identifier,
              watch.state, watch.next_due_at_utc, watch.expires_at_utc, payload))

    def register(self, watch, trigger, *, max_active_watches,
                 functional_provenance=None):
        if not isinstance(watch, TargetedMarketWatchV1) or not isinstance(
                trigger, TargetedMarketWatchTriggerV1):
            raise ValueError("validated watch and trigger required")
        if trigger.watch_id != watch.watch_id:
            raise ValueError("trigger/watch identity mismatch")
        if (functional_provenance is not None and not isinstance(
                functional_provenance, FunctionalEffectProvenanceV1)):
            raise ValueError("validated functional effect provenance required")
        with self._connection:
            prior_trigger = self.get_trigger(trigger.watch_trigger_id)
            if prior_trigger is not None:
                expected = trigger.to_dict()
                comparable = {
                    key: value for key, value in expected.items()
                    if key not in {"registered_at_utc", "trigger_timestamp_utc"}
                }
                prior_comparable = {
                    key: value for key, value in prior_trigger.items()
                    if key not in {"registered_at_utc", "trigger_timestamp_utc"}
                }
                if prior_comparable != comparable:
                    raise sqlite3.IntegrityError(
                        "conflicting targeted market watch trigger identity")
                self._record_functional_effect(
                    "MARKET_WATCH_TRIGGER", trigger.watch_trigger_id,
                    self._json(prior_trigger),
                    created_at_utc=prior_trigger["registered_at_utc"],
                    provenance=functional_provenance)
                return False
            existing = self.get(watch.watch_id)
            if (watch.state == "ACTIVE" and (existing is None or existing.state != "ACTIVE")
                    and self.active_count() >= max_active_watches):
                raise MarketWatchCapacityError("maximum active targeted watches reached")
            self._save_watch(watch)
            payload = self._json(trigger.to_dict())
            self._connection.execute("""
                INSERT INTO targeted_market_watch_trigger
                (watch_trigger_id,watch_id,trigger_type,trigger_id,registered_at_utc,payload_json)
                VALUES(?,?,?,?,?,?)
            """, (trigger.watch_trigger_id, trigger.watch_id, trigger.trigger_type,
                  trigger.trigger_id, trigger.registered_at_utc, payload))
            self._record_functional_effect(
                "MARKET_WATCH_TRIGGER", trigger.watch_trigger_id, payload,
                created_at_utc=trigger.registered_at_utc,
                provenance=functional_provenance)
        return True

    def confirm_trigger_effect(self, watch_trigger_id, *,
                               functional_provenance=None):
        """Capture the durable receipt for an exact early replay."""
        with self._connection:
            trigger = self.get_trigger(watch_trigger_id)
            if trigger is None:
                raise ValueError("unknown targeted market watch trigger")
            return self._record_functional_effect(
                "MARKET_WATCH_TRIGGER", watch_trigger_id,
                self._json(trigger),
                created_at_utc=trigger["registered_at_utc"],
                provenance=functional_provenance)

    def record_attempt(self, watch, attempt):
        if not isinstance(watch, TargetedMarketWatchV1) or not isinstance(
                attempt, TargetedMarketWatchAttemptV1):
            raise ValueError("validated watch and attempt required")
        if attempt.watch_id != watch.watch_id:
            raise ValueError("attempt/watch identity mismatch")
        with self._connection:
            payload = self._json(attempt.to_dict())
            row = self._connection.execute(
                "SELECT payload_json FROM targeted_market_watch_attempt WHERE attempt_id=?",
                (attempt.attempt_id,)).fetchone()
            if row is not None and row[0] != payload:
                raise sqlite3.IntegrityError("conflicting watch attempt identity")
            self._connection.execute("""
                INSERT OR IGNORE INTO targeted_market_watch_attempt
                (attempt_id,watch_id,due_at_utc,attempted_at_utc,status,
                 resulting_shadow_observation_id,reason_code,payload_json)
                VALUES(?,?,?,?,?,?,?,?)
            """, (attempt.attempt_id, attempt.watch_id, attempt.due_at_utc,
                  attempt.attempted_at_utc, attempt.status,
                  attempt.resulting_shadow_observation_id, attempt.reason_code, payload))
            self._save_watch(watch)

    def get(self, watch_id):
        row = self._connection.execute(
            "SELECT payload_json FROM targeted_market_watch WHERE watch_id=?", (watch_id,)).fetchone()
        return None if row is None else TargetedMarketWatchV1.from_dict(json.loads(row[0]))

    def get_by_asset(self, *, chain, asset):
        if not isinstance(asset, CanonicalAssetReferenceV1):
            raise ValueError("validated canonical asset required")
        row = self._connection.execute("""
            SELECT payload_json FROM targeted_market_watch
            WHERE chain=? AND asset_kind=? AND COALESCE(asset_identifier,'')=COALESCE(?,'')
        """, (chain, asset.kind, asset.identifier)).fetchone()
        return None if row is None else TargetedMarketWatchV1.from_dict(json.loads(row[0]))

    def get_trigger(self, watch_trigger_id):
        row = self._connection.execute("""
            SELECT payload_json FROM targeted_market_watch_trigger
             WHERE watch_trigger_id=?
        """, (watch_trigger_id,)).fetchone()
        return None if row is None else json.loads(row[0])

    def list_watches(self, *, state=None):
        sql, parameters = "SELECT payload_json FROM targeted_market_watch", []
        if state is not None:
            sql += " WHERE state=?"
            parameters.append(state)
        sql += " ORDER BY next_due_at_utc,watch_id"
        return tuple(TargetedMarketWatchV1.from_dict(json.loads(row[0]))
                     for row in self._connection.execute(sql, parameters))

    def list_triggers(self, watch_id=None):
        sql, parameters = "SELECT payload_json FROM targeted_market_watch_trigger", []
        if watch_id is not None:
            sql += " WHERE watch_id=?"
            parameters.append(watch_id)
        sql += " ORDER BY registered_at_utc,watch_trigger_id"
        return tuple(json.loads(row[0]) for row in self._connection.execute(sql, parameters))

    def list_attempts(self, watch_id=None):
        sql, parameters = "SELECT payload_json FROM targeted_market_watch_attempt", []
        if watch_id is not None:
            sql += " WHERE watch_id=?"
            parameters.append(watch_id)
        sql += " ORDER BY attempted_at_utc,attempt_id"
        return tuple(json.loads(row[0]) for row in self._connection.execute(sql, parameters))

    def active_count(self):
        return int(self._connection.execute(
            "SELECT COUNT(*) FROM targeted_market_watch WHERE state='ACTIVE'").fetchone()[0])

    def summary(self, *, now_utc):
        now = utc_timestamp(now_utc)
        states = {row[0]: int(row[1]) for row in self._connection.execute(
            "SELECT state,COUNT(*) FROM targeted_market_watch GROUP BY state")}
        attempts = {row[0]: int(row[1]) for row in self._connection.execute(
            "SELECT status,COUNT(*) FROM targeted_market_watch_attempt GROUP BY status")}
        counts = [int(row[0]) for row in self._connection.execute(
            "SELECT successful_observation_count FROM (SELECT json_extract(payload_json,'$.successful_observation_count') successful_observation_count FROM targeted_market_watch)")]
        assets = [dict(row) for row in self._connection.execute("""
            SELECT w.chain,w.asset_kind,w.asset_identifier,
                   MIN(a.attempted_at_utc) first_observation,
                   MAX(a.attempted_at_utc) last_observation,COUNT(a.attempt_id) observation_count
            FROM targeted_market_watch w LEFT JOIN targeted_market_watch_attempt a
              ON a.watch_id=w.watch_id AND a.status='SUCCESS'
            GROUP BY w.watch_id ORDER BY w.chain,w.asset_kind,w.asset_identifier
        """)]
        return {
            "active_watches": states.get("ACTIVE", 0),
            "expired_watches": states.get("EXPIRED", 0),
            "due_now": int(self._connection.execute("""
                SELECT COUNT(*) FROM targeted_market_watch
                WHERE state='ACTIVE' AND next_due_at_utc<=? AND expires_at_utc>?
            """, (now, now)).fetchone()[0]),
            "successful_attempts": attempts.get("SUCCESS", 0),
            "failed_attempts": attempts.get("FAILED", 0),
            "rate_limited_attempts": attempts.get("RATE_LIMITED", 0),
            "observations_per_watch": {
                "min": min(counts) if counts else 0,
                "max": max(counts) if counts else 0,
                "mean": sum(counts) / len(counts) if counts else 0.0,
            },
            "assets": assets,
        }

    def close(self):
        self._connection.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
