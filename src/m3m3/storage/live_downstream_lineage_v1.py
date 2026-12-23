"""Restart-safe isolated state for bounded live lineage polling."""
from __future__ import annotations

from dataclasses import replace
import json
from pathlib import Path
import sqlite3

from m3m3.events.canonical_trade_v1 import CanonicalAssetReferenceV1, CanonicalWalletTradeV1
from m3m3.events.downstream_token_flow_v1 import WalletAssetBalanceEvidenceV1
from m3m3.events.live_downstream_lineage_v1 import (
    LiveLineageWalletWatchV1, LiveTokenLineageWatchV1,
    OBSERVABLE_LINEAGE_STATES, OBSERVABLE_WALLET_STATES, expiry_from,
)
from m3m3.events.wallet_v1 import utc_timestamp
from m3m3.storage.database_identity_v1 import (
    DATABASE_IDENTITY_TABLE, ensure_database_identity,
)
from m3m3.storage.functional_effect_receipt_v1 import (
    FUNCTIONAL_EFFECT_RECEIPT_TABLE, FunctionalEffectReceiptStoreMixin,
    canonical_effect_digest, functional_effect_provenance,
)
from m3m3.wallet_intelligence.downstream_token_flow_v1 import LineageWatchPolicyV1, create_wallet_token_lineage

_TABLES = {"live_token_lineage", "live_lineage_wallet", "live_lineage_balance",
           "live_lineage_processing_state", DATABASE_IDENTITY_TABLE,
           FUNCTIONAL_EFFECT_RECEIPT_TABLE}


class LiveTokenLineageWatchStoreV1(FunctionalEffectReceiptStoreMixin):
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
                raise ValueError("live lineage watches require a dedicated database")
            self._connection.executescript("""
              CREATE TABLE IF NOT EXISTS live_token_lineage(
                lineage_id TEXT PRIMARY KEY, root_buy_event_id TEXT UNIQUE NOT NULL,
                state TEXT NOT NULL, expires_at_utc TEXT NOT NULL, payload_json TEXT NOT NULL);
              CREATE TABLE IF NOT EXISTS live_lineage_wallet(
                lineage_id TEXT NOT NULL, chain TEXT NOT NULL, wallet_address TEXT NOT NULL,
                state TEXT NOT NULL, hop_depth INTEGER NOT NULL, watch_start_slot INTEGER,
                watch_start_timestamp_utc TEXT NOT NULL, payload_json TEXT NOT NULL,
                PRIMARY KEY(lineage_id,wallet_address));
              CREATE INDEX IF NOT EXISTS llw_active_wallet
                ON live_lineage_wallet(state,chain,wallet_address);
              CREATE TABLE IF NOT EXISTS live_lineage_balance(
                lineage_id TEXT NOT NULL, evidence_id TEXT NOT NULL,
                wallet_address TEXT NOT NULL, observed_at_utc TEXT NOT NULL,
                payload_json TEXT NOT NULL, PRIMARY KEY(lineage_id,evidence_id,wallet_address));
              CREATE TABLE IF NOT EXISTS live_lineage_processing_state(
                chain TEXT NOT NULL, wallet_address TEXT NOT NULL, commitment TEXT NOT NULL,
                bootstrap_before TEXT, bootstrap_newest_signature TEXT,
                bootstrap_newest_slot INTEGER, coverage_partial INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY(chain,wallet_address,commitment));
            """)
            self.database_identity = ensure_database_identity(
                self._connection, role="lineage")
            self._initialize_functional_effect_receipts()
        except Exception:
            self._connection.close()
            raise

    @staticmethod
    def _json(value):
        return json.dumps(value, sort_keys=True, separators=(",", ":"))

    def _save_lineage(self, watch):
        self._connection.execute("""
          INSERT INTO live_token_lineage(lineage_id,root_buy_event_id,state,expires_at_utc,payload_json)
          VALUES(?,?,?,?,?) ON CONFLICT(lineage_id) DO UPDATE SET
          state=excluded.state,expires_at_utc=excluded.expires_at_utc,payload_json=excluded.payload_json
        """, (watch.lineage_id, watch.root_buy_event_id, watch.state,
              watch.expires_at_utc, self._json(watch.to_dict())))

    def _save_wallet(self, watch):
        self._connection.execute("""
          INSERT INTO live_lineage_wallet
          (lineage_id,chain,wallet_address,state,hop_depth,watch_start_slot,
           watch_start_timestamp_utc,payload_json) VALUES(?,?,?,?,?,?,?,?)
          ON CONFLICT(lineage_id,wallet_address) DO UPDATE SET
          state=excluded.state,hop_depth=MIN(hop_depth,excluded.hop_depth),
          watch_start_slot=COALESCE(watch_start_slot,excluded.watch_start_slot),
          watch_start_timestamp_utc=MIN(watch_start_timestamp_utc,excluded.watch_start_timestamp_utc),
          payload_json=excluded.payload_json
        """, (watch.lineage_id, watch.chain, watch.wallet_address, watch.state,
              watch.hop_depth, watch.watch_start_slot, watch.watch_start_timestamp_utc,
              self._json(watch.to_dict())))

    @staticmethod
    def _root_effect_payload(lineage, member):
        return {
            "lineage_id": lineage.lineage_id,
            "chain": lineage.chain,
            "root_buy_event_id": lineage.root_buy_event_id,
            "root_wallet": lineage.root_wallet,
            "asset": lineage.asset.to_dict(),
            "root_raw_amount": lineage.root_raw_amount,
            "root_decimals": lineage.root_decimals,
            "root_timestamp_utc": lineage.root_timestamp_utc,
            "max_hops": lineage.max_hops,
            "max_wallets": lineage.max_wallets,
            "watch_start_slot": member.watch_start_slot,
            "watch_start_timestamp_utc": member.watch_start_timestamp_utc,
        }

    @staticmethod
    def _member_effect_payload(member):
        return {
            "lineage_id": member.lineage_id,
            "chain": member.chain,
            "wallet_address": member.wallet_address,
            "asset": member.asset.to_dict(),
            "hop_depth": member.hop_depth,
            "discovered_from_wallet": member.discovered_from_wallet,
            "discovered_by_transfer_id": member.discovered_by_transfer_id,
            "watch_start_slot": member.watch_start_slot,
            "watch_start_timestamp_utc": member.watch_start_timestamp_utc,
        }

    def register_root_buy(self, trade, *, now_utc, root_slot=None,
                          policy=LineageWatchPolicyV1(), root_balance=None):
        if not isinstance(trade, CanonicalWalletTradeV1) or trade.trade_type != "BUY":
            raise ValueError("validated canonical BUY required")
        lineage = create_wallet_token_lineage(trade)
        provenance = functional_effect_provenance(
            source_chain=trade.chain, source_signature=trade.tx_hash,
            source_wallets=(trade.wallet_address,),
            source_scope_key=lineage.lineage_id)
        existing = self.get_lineage(lineage.lineage_id)
        if existing is not None:
            immutable = (
                existing.chain, existing.root_buy_event_id,
                existing.root_wallet, existing.asset,
                existing.root_raw_amount, existing.root_decimals,
                existing.root_timestamp_utc,
            )
            expected = (
                lineage.chain, lineage.root_buy_event_id,
                lineage.root_wallet, lineage.asset,
                lineage.root_raw_amount, lineage.root_decimals,
                lineage.root_timestamp_utc,
            )
            if immutable != expected:
                raise sqlite3.IntegrityError(
                    "conflicting live lineage root identity")
            member = self.get_wallet(
                existing.lineage_id, existing.root_wallet)
            if member is None:
                raise sqlite3.IntegrityError(
                    "live lineage root member is missing")
            with self._connection:
                self._record_functional_effect(
                    "LINEAGE_ROOT", existing.lineage_id,
                    self._root_effect_payload(existing, member),
                    created_at_utc=now_utc, provenance=provenance)
            # Root creation and balance evidence live in separate commits.
            # A crash between them must be repairable by replaying the BUY.
            if root_balance is not None:
                self.append_balance(
                    existing.lineage_id, root_balance,
                    source_signature=trade.tx_hash,
                    source_wallets=(trade.wallet_address,))
            return existing
        watch = LiveTokenLineageWatchV1(
            lineage.lineage_id, lineage.chain, lineage.root_buy_event_id,
            lineage.root_wallet, lineage.asset, lineage.root_raw_amount,
            lineage.root_decimals, lineage.root_timestamp_utc, "ACTIVE",
            now_utc, expiry_from(lineage.root_timestamp_utc, policy.max_age_seconds),
            policy.max_hops, policy.max_wallets_per_lineage, 1, 0)
        member = LiveLineageWalletWatchV1(
            lineage.lineage_id, lineage.chain, lineage.root_wallet, lineage.asset, 0,
            None, None, root_slot, lineage.root_timestamp_utc)
        with self._connection:
            self._save_lineage(watch)
            self._save_wallet(member)
            self._record_functional_effect(
                "LINEAGE_ROOT", watch.lineage_id,
                self._root_effect_payload(watch, member),
                created_at_utc=now_utc, provenance=provenance)
        if root_balance is not None:
            self.append_balance(
                watch.lineage_id, root_balance,
                source_signature=trade.tx_hash,
                source_wallets=(trade.wallet_address,))
        return watch

    def add_child(self, lineage_id, *, wallet_address, parent_wallet, transfer_id,
                  hop_depth, start_slot, start_timestamp_utc,
                  allow_expired=False, source_signature=None):
        if type(allow_expired) is not bool:
            raise ValueError("allow expired must be a boolean")
        lineage = self.get_lineage(lineage_id)
        historical_expired = bool(
            allow_expired and lineage is not None and
            lineage.state == "EXPIRED")
        if (lineage is None or
                (lineage.state not in OBSERVABLE_LINEAGE_STATES and
                 not historical_expired)):
            return None
        provenance = (None if source_signature is None else
                      functional_effect_provenance(
                          source_chain=lineage.chain,
                          source_signature=source_signature,
                          source_wallets=(parent_wallet, wallet_address),
                          source_scope_key=lineage_id))
        existing = self.get_wallet(lineage_id, wallet_address)
        if existing is not None:
            # A wallet may legitimately receive later transfers after its
            # first membership was established.  Only a replay claiming the
            # same creating transfer must match that immutable provenance.
            if existing.discovered_by_transfer_id != transfer_id:
                return existing
            expected = (
                lineage.chain, wallet_address, lineage.asset, hop_depth,
                parent_wallet, transfer_id, start_slot,
                utc_timestamp(start_timestamp_utc),
            )
            actual = (
                existing.chain, existing.wallet_address, existing.asset,
                existing.hop_depth, existing.discovered_from_wallet,
                existing.discovered_by_transfer_id, existing.watch_start_slot,
                existing.watch_start_timestamp_utc,
            )
            if actual != expected:
                raise sqlite3.IntegrityError(
                    "conflicting live lineage member identity")
            with self._connection:
                self._record_functional_effect(
                    "LINEAGE_MEMBER",
                    f"{lineage_id}:{wallet_address}",
                    self._member_effect_payload(existing),
                    created_at_utc=existing.watch_start_timestamp_utc,
                    provenance=provenance)
            return existing
        if hop_depth > lineage.max_hops or lineage.active_wallet_count >= lineage.max_wallets:
            reasons = tuple(sorted(set(lineage.reason_codes + (
                "HOP_LIMIT_REACHED" if hop_depth > lineage.max_hops else "WALLET_LIMIT_REACHED",))))
            self.set_lineage_state(
                lineage_id, "LIMIT_REACHED", reasons,
                source_signature=source_signature,
                source_wallets=(parent_wallet, wallet_address))
            return None
        member = LiveLineageWalletWatchV1(
            lineage_id, lineage.chain, wallet_address, lineage.asset, hop_depth,
            parent_wallet, transfer_id, start_slot, start_timestamp_utc,
            state=("EXPIRED" if historical_expired else
                   "AMBIGUOUS" if lineage.state == "AMBIGUOUS" else "ACTIVE"))
        with self._connection:
            self._save_wallet(member)
            self._save_lineage(replace(
                lineage, active_wallet_count=lineage.active_wallet_count + 1,
                max_observed_hop=max(lineage.max_observed_hop, hop_depth)))
            self._record_functional_effect(
                "LINEAGE_MEMBER", f"{lineage_id}:{wallet_address}",
                self._member_effect_payload(member),
                created_at_utc=member.watch_start_timestamp_utc,
                provenance=provenance)
        return member

    def append_balance(self, lineage_id, evidence, *, source_signature=None,
                       source_wallets=()):
        if not isinstance(evidence, WalletAssetBalanceEvidenceV1):
            raise ValueError("validated balance evidence required")
        lineage = self.get_lineage(lineage_id)
        if (lineage is None or evidence.chain != lineage.chain or
                evidence.asset != lineage.asset):
            raise ValueError("balance evidence contradicts lineage scope")
        payload = {**evidence.__dict__, "asset": evidence.asset.to_dict()}
        encoded = self._json(payload)
        provenance = (None if source_signature is None else
                      functional_effect_provenance(
                          source_chain=lineage.chain,
                          source_signature=source_signature,
                          source_wallets=tuple(source_wallets) +
                          (evidence.wallet_address,),
                          source_scope_key=lineage_id))
        with self._connection:
            existing = self._connection.execute("""
              SELECT payload_json FROM live_lineage_balance
               WHERE lineage_id=? AND evidence_id=? AND wallet_address=?
            """, (lineage_id, evidence.source_evidence_id,
                  evidence.wallet_address)).fetchone()
            if existing is not None:
                if existing[0] != encoded:
                    raise sqlite3.IntegrityError(
                        "conflicting live lineage balance identity")
                self._record_functional_effect(
                    "LINEAGE_BALANCE",
                    f"{lineage_id}:{evidence.source_evidence_id}:"
                    f"{evidence.wallet_address}", encoded,
                    created_at_utc=evidence.observed_at_utc,
                    provenance=provenance)
                return False
            self._connection.execute("""
              INSERT INTO live_lineage_balance
              (lineage_id,evidence_id,wallet_address,observed_at_utc,payload_json)
              VALUES(?,?,?,?,?)
            """, (lineage_id, evidence.source_evidence_id, evidence.wallet_address,
                  evidence.observed_at_utc, encoded))
            self._record_functional_effect(
                "LINEAGE_BALANCE",
                f"{lineage_id}:{evidence.source_evidence_id}:"
                f"{evidence.wallet_address}", encoded,
                created_at_utc=evidence.observed_at_utc,
                provenance=provenance)
        return True

    def list_balances(self, lineage_id=None):
        sql, args = "SELECT payload_json FROM live_lineage_balance", []
        if lineage_id is not None:
            sql += " WHERE lineage_id=?"; args.append(lineage_id)
        rows = []
        for row in self._connection.execute(sql, args):
            value = json.loads(row[0]); value["asset"] = CanonicalAssetReferenceV1.from_dict(value["asset"])
            rows.append(WalletAssetBalanceEvidenceV1(**value))
        return tuple(rows)

    def get_lineage(self, lineage_id):
        row = self._connection.execute(
            "SELECT payload_json FROM live_token_lineage WHERE lineage_id=?", (lineage_id,)).fetchone()
        return None if row is None else LiveTokenLineageWatchV1.from_dict(json.loads(row[0]))

    def list_lineages(self, state=None):
        sql, args = "SELECT payload_json FROM live_token_lineage", []
        if state is not None:
            sql += " WHERE state=?"; args.append(state)
        sql += " ORDER BY lineage_id"
        return tuple(LiveTokenLineageWatchV1.from_dict(json.loads(row[0]))
                     for row in self._connection.execute(sql, args))

    def get_wallet(self, lineage_id, wallet):
        row = self._connection.execute("""
          SELECT payload_json FROM live_lineage_wallet WHERE lineage_id=? AND wallet_address=?
        """, (lineage_id, wallet)).fetchone()
        return None if row is None else LiveLineageWalletWatchV1.from_dict(json.loads(row[0]))

    def list_wallets(self, *, state=None, wallet=None):
        clauses, args = [], []
        if state is not None: clauses.append("state=?"); args.append(state)
        if wallet is not None: clauses.append("wallet_address=?"); args.append(wallet)
        sql = "SELECT payload_json FROM live_lineage_wallet"
        if clauses: sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY chain,wallet_address,lineage_id"
        return tuple(LiveLineageWalletWatchV1.from_dict(json.loads(row[0]))
                     for row in self._connection.execute(sql, args))

    def mark_wallet_reason(self, chain, wallet, reason):
        for member in self.list_wallets(wallet=wallet):
            if member.state not in OBSERVABLE_WALLET_STATES:
                continue
            if member.chain != chain: continue
            updated = replace(member, reason_codes=tuple(sorted(set(member.reason_codes + (reason,)))))
            with self._connection: self._save_wallet(updated)

    def mark_wallet_bootstrap_complete(self, chain, wallet):
        for member in self.list_wallets(wallet=wallet):
            if member.state not in OBSERVABLE_WALLET_STATES:
                continue
            if member.chain == chain and not member.bootstrap_complete:
                with self._connection:
                    self._save_wallet(replace(member, bootstrap_complete=True))

    def mark_member_bootstrap_complete(self, lineage_id, wallet):
        """Complete only the lineage scope proven by its V6 bootstrap stream."""
        member = self.get_wallet(lineage_id, wallet)
        if member is None:
            raise ValueError("unknown lineage wallet membership")
        if not member.bootstrap_complete:
            with self._connection:
                self._save_wallet(replace(member, bootstrap_complete=True))
        return self.get_wallet(lineage_id, wallet)

    def processing_state(self, chain, wallet, commitment):
        row = self._connection.execute("""
          SELECT bootstrap_before,bootstrap_newest_signature,bootstrap_newest_slot,coverage_partial
          FROM live_lineage_processing_state WHERE chain=? AND wallet_address=? AND commitment=?
        """, (chain, wallet, commitment)).fetchone()
        return None if row is None else dict(row)

    def save_processing_state(self, chain, wallet, commitment, *, before=None,
                              newest_signature=None, newest_slot=None, partial=False):
        with self._connection:
            self._connection.execute("""
              INSERT INTO live_lineage_processing_state
              (chain,wallet_address,commitment,bootstrap_before,bootstrap_newest_signature,
               bootstrap_newest_slot,coverage_partial) VALUES(?,?,?,?,?,?,?)
              ON CONFLICT(chain,wallet_address,commitment) DO UPDATE SET
              bootstrap_before=excluded.bootstrap_before,
              bootstrap_newest_signature=COALESCE(live_lineage_processing_state.bootstrap_newest_signature,excluded.bootstrap_newest_signature),
              bootstrap_newest_slot=COALESCE(live_lineage_processing_state.bootstrap_newest_slot,excluded.bootstrap_newest_slot),
              coverage_partial=excluded.coverage_partial
            """, (chain, wallet, commitment, before, newest_signature, newest_slot, int(partial)))

    def expire(self, now_utc):
        now = utc_timestamp(now_utc); count = 0
        for lineage in self.list_lineages():
            if lineage.state not in OBSERVABLE_LINEAGE_STATES:
                continue
            if now >= lineage.expires_at_utc:
                with self._connection:
                    self._save_lineage(replace(lineage, state="EXPIRED"))
                    for member in self.list_wallets():
                        if (member.lineage_id == lineage.lineage_id
                                and member.state in OBSERVABLE_WALLET_STATES):
                            self._save_wallet(replace(member, state="EXPIRED"))
                count += 1
        return count

    def set_lineage_state(self, lineage_id, state, reasons=(), *,
                          source_signature=None, source_wallets=()):
        lineage = self.get_lineage(lineage_id)
        if lineage is None:
            raise ValueError("unknown lineage")
        updated = replace(
            lineage, state=state,
            reason_codes=tuple(sorted(set(lineage.reason_codes + tuple(reasons)))))
        effect_payload = {
            "lineage_id": lineage_id,
            "state": updated.state,
            "reason_codes": updated.reason_codes,
        }
        effect_identity = (
            f"{lineage_id}:{state}:{canonical_effect_digest(effect_payload)}")
        provenance = (None if source_signature is None else
                      functional_effect_provenance(
                          source_chain=lineage.chain,
                          source_signature=source_signature,
                          source_wallets=source_wallets,
                          source_scope_key=lineage_id))
        existing_receipt = self.functional_effect_receipt_by_identity(
            effect_kind="LINEAGE_STATE_TRANSITION",
            effect_identity=effect_identity)
        if (updated == lineage and existing_receipt is not None and
                existing_receipt.provenance != provenance):
            return updated
        with self._connection:
            self._save_lineage(updated)
            if state != "ACTIVE":
                wallet_state = "AMBIGUOUS" if state == "AMBIGUOUS" else (
                    "EXPIRED" if state == "EXPIRED" else "COMPLETED")
                for member in self.list_wallets():
                    if (member.lineage_id == lineage_id
                            and member.state in OBSERVABLE_WALLET_STATES):
                        self._save_wallet(replace(member, state=wallet_state))
            self._record_functional_effect(
                "LINEAGE_STATE_TRANSITION", effect_identity, effect_payload,
                provenance=provenance)
        return updated

    def summary(self):
        lineages = self.list_lineages(); wallets = self.list_wallets()
        observable = [row for row in lineages
                      if row.state in OBSERVABLE_LINEAGE_STATES]
        return {
            "active_lineages": len(observable),
            "observable_lineages": len(observable),
            "ambiguous_lineages": sum(row.state == "AMBIGUOUS" for row in lineages),
            "expired_lineages": sum(row.state == "EXPIRED" for row in lineages),
            "watched_wallets": len({(w.chain, w.wallet_address)
                                    for w in wallets
                                    if w.state in OBSERVABLE_WALLET_STATES}),
            "bootstrap_partial_coverage_count": sum(
                "WATCH_BOOTSTRAP_COVERAGE_PARTIAL" in w.reason_codes
                for w in wallets),
        }

    def close(self): self._connection.close()
    def __enter__(self): return self
    def __exit__(self, *exc): self.close()
