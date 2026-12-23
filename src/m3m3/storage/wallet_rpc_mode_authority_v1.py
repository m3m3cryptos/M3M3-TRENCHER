"""Durable authority and audit manifest for Wallet RPC mode transitions.

The authority database is a campaign-state sidecar.  It is intentionally
separate from the V6 work queue so removing ``--wallet-rpc-work-db`` cannot
silently turn an authoritative V6 campaign back into a legacy writer.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import sqlite3
import uuid

from m3m3.events.wallet_v1 import utc_timestamp
from m3m3.storage.wallet_rpc_binding_v1 import (
    BINDING_VERSION, WalletRpcActivationBindingV1,
)


SCHEMA_VERSION = "m3m3-wallet-rpc-mode-authority/v2"
AUTHORITY_DOMAIN_VERSION = "m3m3-wallet-rpc-authority-domain/v1"
AUTHORITY_KEY = "wallet-intelligence"
AUTHORITY_STATES = frozenset({
    "LEGACY_ACTIVE", "V6_PENDING_ACTIVATION", "V6_ACTIVE",
    "ROLLBACK_PENDING", "BLOCKED",
})
MANIFEST_STATES = frozenset({
    "CREATED", "SNAPSHOTTED", "RECONCILING", "VALIDATED", "ACTIVE",
    "ROLLBACK_PENDING", "ROLLED_BACK", "BLOCKED",
})
RECONCILIATION_STATES = frozenset({"PENDING", "READY"})

_TABLES = {
    "wallet_rpc_authority_identity_v1",
    "wallet_rpc_activation_binding_v1",
    "wallet_rpc_mode_authority_v1",
    "wallet_rpc_activation_manifest_v1",
    "wallet_rpc_activation_seed_v1",
    "wallet_rpc_activation_lineage_scope_v1",
    "wallet_rpc_rollback_cursor_v1",
}


SCHEMA_SQL = """
PRAGMA foreign_keys=ON;

CREATE TABLE IF NOT EXISTS wallet_rpc_authority_identity_v1 (
    authority_key TEXT PRIMARY KEY CHECK(authority_key='wallet-intelligence'),
    authority_domain_id TEXT NOT NULL UNIQUE CHECK(length(authority_domain_id)=32),
    campaign_id TEXT NOT NULL UNIQUE CHECK(length(campaign_id)=32),
    authority_epoch INTEGER NOT NULL DEFAULT 0 CHECK(authority_epoch>=0),
    active_binding_digest TEXT CHECK(
        active_binding_digest IS NULL OR length(active_binding_digest)=64),
    created_at_utc TEXT NOT NULL,
    schema_version TEXT NOT NULL
        CHECK(schema_version='m3m3-wallet-rpc-mode-authority/v2')
);

CREATE TABLE IF NOT EXISTS wallet_rpc_mode_authority_v1 (
    authority_key TEXT PRIMARY KEY CHECK(authority_key='wallet-intelligence'),
    state TEXT NOT NULL CHECK(state IN (
        'LEGACY_ACTIVE','V6_PENDING_ACTIVATION','V6_ACTIVE',
        'ROLLBACK_PENDING','BLOCKED')),
    active_manifest_id TEXT
        REFERENCES wallet_rpc_activation_manifest_v1(activation_id),
    work_db_path TEXT,
    work_db_schema_version TEXT,
    updated_at_utc TEXT NOT NULL,
    schema_version TEXT NOT NULL
        CHECK(schema_version='m3m3-wallet-rpc-mode-authority/v2'),
    CHECK(
        (state='LEGACY_ACTIVE' AND active_manifest_id IS NULL AND
         work_db_path IS NULL AND work_db_schema_version IS NULL) OR
        (state<>'LEGACY_ACTIVE' AND active_manifest_id IS NOT NULL AND
         work_db_path IS NOT NULL AND work_db_schema_version IS NOT NULL)
    )
);

CREATE TABLE IF NOT EXISTS wallet_rpc_activation_manifest_v1 (
    activation_id TEXT PRIMARY KEY,
    source_mode TEXT NOT NULL CHECK(source_mode='legacy'),
    target_mode TEXT NOT NULL CHECK(target_mode='v6'),
    state TEXT NOT NULL CHECK(state IN (
        'CREATED','SNAPSHOTTED','RECONCILING','VALIDATED','ACTIVE',
        'ROLLBACK_PENDING','ROLLED_BACK','BLOCKED')),
    created_at_utc TEXT NOT NULL,
    snapshotted_at_utc TEXT,
    validated_at_utc TEXT,
    activated_at_utc TEXT,
    rollback_started_at_utc TEXT,
    completed_at_utc TEXT,
    work_db_path TEXT NOT NULL,
    work_db_schema_version TEXT NOT NULL,
    legacy_cursor_snapshot_digest TEXT,
    lineage_scope_snapshot_digest TEXT,
    validation_status TEXT NOT NULL CHECK(validation_status IN (
        'PENDING','VALIDATED','BLOCKED')),
    reason TEXT,
    schema_version TEXT NOT NULL
        CHECK(schema_version='m3m3-wallet-rpc-mode-authority/v2'),
    CHECK(state='BLOCKED' OR
          ((state IN ('SNAPSHOTTED','RECONCILING','VALIDATED','ACTIVE',
                      'ROLLBACK_PENDING','ROLLED_BACK')) =
           (snapshotted_at_utc IS NOT NULL))),
    CHECK(state='BLOCKED' OR
          ((state IN ('VALIDATED','ACTIVE','ROLLBACK_PENDING','ROLLED_BACK')) =
           (validated_at_utc IS NOT NULL))),
    CHECK(state='BLOCKED' OR
          ((state IN ('ACTIVE','ROLLBACK_PENDING','ROLLED_BACK')) =
           (activated_at_utc IS NOT NULL))),
    CHECK(state='BLOCKED' OR
          ((state IN ('ROLLBACK_PENDING','ROLLED_BACK')) =
           (rollback_started_at_utc IS NOT NULL))),
    CHECK((state='ROLLED_BACK') = (completed_at_utc IS NOT NULL)),
    CHECK((validation_status='BLOCKED') = (reason IS NOT NULL))
);

CREATE TABLE IF NOT EXISTS wallet_rpc_activation_binding_v1 (
    activation_id TEXT PRIMARY KEY
        REFERENCES wallet_rpc_activation_manifest_v1(activation_id),
    campaign_id TEXT NOT NULL,
    functional_set_id TEXT NOT NULL CHECK(length(functional_set_id)=64),
    functional_roles_json TEXT NOT NULL,
    work_schema_version TEXT NOT NULL,
    binding_digest TEXT NOT NULL UNIQUE CHECK(length(binding_digest)=64),
    created_at_utc TEXT NOT NULL,
    binding_version TEXT NOT NULL
        CHECK(binding_version='m3m3-wallet-rpc-activation-binding/v1')
);

CREATE TABLE IF NOT EXISTS wallet_rpc_activation_seed_v1 (
    activation_id TEXT NOT NULL REFERENCES wallet_rpc_activation_manifest_v1,
    chain TEXT NOT NULL,
    wallet_address TEXT NOT NULL,
    commitment TEXT NOT NULL CHECK(commitment IN ('confirmed','finalized')),
    legacy_cursor_signature TEXT,
    legacy_cursor_slot INTEGER CHECK(
        legacy_cursor_slot IS NULL OR legacy_cursor_slot >= 0),
    expected_stream_id TEXT NOT NULL,
    reconciliation_state TEXT NOT NULL DEFAULT 'PENDING'
        CHECK(reconciliation_state IN ('PENDING','READY')),
    reconciled_at_utc TEXT,
    schema_version TEXT NOT NULL
        CHECK(schema_version='m3m3-wallet-rpc-mode-authority/v2'),
    PRIMARY KEY(activation_id,chain,wallet_address,commitment),
    CHECK((legacy_cursor_signature IS NULL) =
          (legacy_cursor_slot IS NULL)),
    CHECK((reconciliation_state='READY') =
          (reconciled_at_utc IS NOT NULL))
);

CREATE TABLE IF NOT EXISTS wallet_rpc_activation_lineage_scope_v1 (
    activation_id TEXT NOT NULL REFERENCES wallet_rpc_activation_manifest_v1,
    chain TEXT NOT NULL,
    wallet_address TEXT NOT NULL,
    commitment TEXT NOT NULL CHECK(commitment IN ('confirmed','finalized')),
    lineage_id TEXT NOT NULL,
    lineage_state TEXT NOT NULL,
    lineage_expires_at_utc TEXT NOT NULL,
    member_state TEXT NOT NULL,
    bootstrap_complete INTEGER NOT NULL CHECK(bootstrap_complete IN (0,1)),
    watch_start_slot INTEGER CHECK(watch_start_slot IS NULL OR watch_start_slot >= 0),
    watch_start_timestamp_utc TEXT NOT NULL,
    legacy_activity_cursor_signature TEXT,
    legacy_activity_cursor_slot INTEGER CHECK(
        legacy_activity_cursor_slot IS NULL OR legacy_activity_cursor_slot >= 0),
    safe_frontier_kind TEXT NOT NULL CHECK(
        safe_frontier_kind='WATCH_START_RESCAN'),
    expected_stream_id TEXT NOT NULL,
    reconciliation_state TEXT NOT NULL DEFAULT 'PENDING'
        CHECK(reconciliation_state IN ('PENDING','READY')),
    reconciled_at_utc TEXT,
    schema_version TEXT NOT NULL
        CHECK(schema_version='m3m3-wallet-rpc-mode-authority/v2'),
    PRIMARY KEY(
        activation_id,chain,wallet_address,commitment,lineage_id),
    CHECK((legacy_activity_cursor_signature IS NULL) =
          (legacy_activity_cursor_slot IS NULL)),
    CHECK((reconciliation_state='READY') =
          (reconciled_at_utc IS NOT NULL))
);

CREATE TABLE IF NOT EXISTS wallet_rpc_rollback_cursor_v1 (
    activation_id TEXT NOT NULL REFERENCES wallet_rpc_activation_manifest_v1,
    chain TEXT NOT NULL,
    wallet_address TEXT NOT NULL,
    commitment TEXT NOT NULL CHECK(commitment IN ('confirmed','finalized')),
    target_signature TEXT NOT NULL,
    target_slot INTEGER NOT NULL CHECK(target_slot >= 0),
    representative_stream_id TEXT NOT NULL,
    reconciliation_state TEXT NOT NULL DEFAULT 'PENDING'
        CHECK(reconciliation_state IN ('PENDING','READY')),
    reconciled_at_utc TEXT,
    schema_version TEXT NOT NULL
        CHECK(schema_version='m3m3-wallet-rpc-mode-authority/v2'),
    PRIMARY KEY(activation_id,chain,wallet_address,commitment),
    CHECK((reconciliation_state='READY') =
          (reconciled_at_utc IS NOT NULL))
);

CREATE TRIGGER IF NOT EXISTS wrma_valid_state_transition
BEFORE UPDATE OF state ON wallet_rpc_mode_authority_v1
WHEN NOT (
    NEW.state=OLD.state OR
    (OLD.state='LEGACY_ACTIVE' AND NEW.state='V6_PENDING_ACTIVATION') OR
    (OLD.state='V6_PENDING_ACTIVATION' AND NEW.state IN ('V6_ACTIVE','BLOCKED')) OR
    (OLD.state='V6_ACTIVE' AND NEW.state='ROLLBACK_PENDING') OR
    (OLD.state='ROLLBACK_PENDING' AND NEW.state='LEGACY_ACTIVE')
)
BEGIN
    SELECT RAISE(ABORT,'invalid wallet RPC mode authority transition');
END;

CREATE TRIGGER IF NOT EXISTS wrai_identity_immutable
BEFORE UPDATE OF authority_domain_id,campaign_id,created_at_utc,schema_version
ON wallet_rpc_authority_identity_v1
BEGIN
    SELECT RAISE(ABORT,'wallet RPC campaign identity is immutable');
END;

CREATE TRIGGER IF NOT EXISTS wrai_epoch_monotonic
BEFORE UPDATE OF authority_epoch ON wallet_rpc_authority_identity_v1
WHEN NEW.authority_epoch<>OLD.authority_epoch+1
BEGIN
    SELECT RAISE(ABORT,'wallet RPC authority epoch must increment by one');
END;

CREATE TRIGGER IF NOT EXISTS wrai_binding_digest_immutable
BEFORE UPDATE OF active_binding_digest ON wallet_rpc_authority_identity_v1
WHEN OLD.active_binding_digest IS NOT NULL AND
     NEW.active_binding_digest IS NOT NULL AND
     NEW.active_binding_digest<>OLD.active_binding_digest
BEGIN
    SELECT RAISE(ABORT,'wallet RPC authority binding digest is immutable');
END;

CREATE TRIGGER IF NOT EXISTS wrai_no_delete
BEFORE DELETE ON wallet_rpc_authority_identity_v1
BEGIN
    SELECT RAISE(ABORT,'wallet RPC campaign identity is immutable');
END;

CREATE TRIGGER IF NOT EXISTS wrmab_no_update
BEFORE UPDATE ON wallet_rpc_activation_binding_v1
BEGIN
    SELECT RAISE(ABORT,'wallet RPC authority binding is immutable');
END;

CREATE TRIGGER IF NOT EXISTS wrmab_no_delete
BEFORE DELETE ON wallet_rpc_activation_binding_v1
BEGIN
    SELECT RAISE(ABORT,'wallet RPC authority binding is immutable');
END;

CREATE TRIGGER IF NOT EXISTS wrmam_valid_state_transition
BEFORE UPDATE OF state ON wallet_rpc_activation_manifest_v1
WHEN NOT (
    NEW.state=OLD.state OR
    (OLD.state='CREATED' AND NEW.state IN ('SNAPSHOTTED','BLOCKED')) OR
    (OLD.state='SNAPSHOTTED' AND NEW.state IN ('RECONCILING','BLOCKED')) OR
    (OLD.state='RECONCILING' AND NEW.state IN ('VALIDATED','BLOCKED')) OR
    (OLD.state='VALIDATED' AND NEW.state IN ('ACTIVE','BLOCKED')) OR
    (OLD.state='ACTIVE' AND NEW.state='ROLLBACK_PENDING') OR
    (OLD.state='ROLLBACK_PENDING' AND NEW.state='ROLLED_BACK')
)
BEGIN
    SELECT RAISE(ABORT,'invalid wallet RPC activation manifest transition');
END;

CREATE TRIGGER IF NOT EXISTS wrmas_snapshot_immutable
BEFORE UPDATE OF chain,wallet_address,commitment,legacy_cursor_signature,
                 legacy_cursor_slot,expected_stream_id
ON wallet_rpc_activation_seed_v1
BEGIN
    SELECT RAISE(ABORT,'wallet RPC activation seed snapshot is immutable');
END;

CREATE TRIGGER IF NOT EXISTS wrmals_snapshot_immutable
BEFORE UPDATE OF chain,wallet_address,commitment,lineage_id,lineage_state,
                 lineage_expires_at_utc,member_state,
                 bootstrap_complete,watch_start_slot,watch_start_timestamp_utc,
                 legacy_activity_cursor_signature,legacy_activity_cursor_slot,
                 safe_frontier_kind,expected_stream_id
ON wallet_rpc_activation_lineage_scope_v1
BEGIN
    SELECT RAISE(ABORT,'wallet RPC activation lineage snapshot is immutable');
END;
"""

AUTHORITY_DOMAIN_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS wallet_rpc_authority_domain_v1 (
    authority_key TEXT PRIMARY KEY CHECK(authority_key='wallet-intelligence'),
    authority_domain_id TEXT NOT NULL UNIQUE CHECK(length(authority_domain_id)=32),
    campaign_id TEXT NOT NULL UNIQUE CHECK(length(campaign_id)=32),
    authority_epoch INTEGER NOT NULL CHECK(authority_epoch>=0),
    state TEXT NOT NULL CHECK(state IN (
        'LEGACY_ACTIVE','V6_PENDING_ACTIVATION','V6_ACTIVE',
        'ROLLBACK_PENDING','BLOCKED')),
    active_manifest_id TEXT,
    active_binding_digest TEXT CHECK(
        active_binding_digest IS NULL OR length(active_binding_digest)=64),
    updated_at_utc TEXT NOT NULL,
    domain_version TEXT NOT NULL
        CHECK(domain_version='m3m3-wallet-rpc-authority-domain/v1')
);
CREATE TRIGGER IF NOT EXISTS wrad_identity_immutable
BEFORE UPDATE OF authority_domain_id,campaign_id,domain_version
ON wallet_rpc_authority_domain_v1
BEGIN
    SELECT RAISE(ABORT,'wallet RPC authority domain identity is immutable');
END;
CREATE TRIGGER IF NOT EXISTS wrad_no_delete
BEFORE DELETE ON wallet_rpc_authority_domain_v1
BEGIN
    SELECT RAISE(ABORT,'wallet RPC authority domain anchor is immutable');
END;
"""


class WalletRpcModeTransitionError(ValueError):
    """A requested mode transition is unsafe or contradicts durable state."""


def wallet_rpc_mode_authority_path(campaign_state_path: str | Path) -> Path:
    path = Path(campaign_state_path)
    return Path(f"{path}.wallet-rpc-mode-v1.sqlite3")


def wallet_rpc_authority_domain_path(campaign_state_path: str | Path) -> Path:
    path = Path(campaign_state_path)
    return Path(f"{path}.wallet-rpc-authority-domain-v1.sqlite3")


def canonical_work_db_path(path: str | Path) -> str:
    return ":memory:" if str(path) == ":memory:" else str(Path(path).resolve())


def _identity(*parts) -> str:
    payload = json.dumps(parts, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(payload.encode()).hexdigest()


def _digest(rows) -> str:
    payload = json.dumps(
        rows, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode()).hexdigest()


@dataclass(frozen=True)
class WalletRpcModeAuthorityV1:
    state: str
    active_manifest_id: str | None
    work_db_path: str | None
    work_db_schema_version: str | None
    updated_at_utc: str
    campaign_id: str
    authority_epoch: int
    active_binding_digest: str | None
    authority_domain_id: str


@dataclass(frozen=True)
class WalletRpcAuthorityDomainV1:
    authority_domain_id: str
    campaign_id: str
    authority_epoch: int
    state: str
    active_manifest_id: str | None
    active_binding_digest: str | None
    updated_at_utc: str


@dataclass(frozen=True)
class WalletRpcActivationManifestV1:
    activation_id: str
    source_mode: str
    target_mode: str
    state: str
    created_at_utc: str
    snapshotted_at_utc: str | None
    validated_at_utc: str | None
    activated_at_utc: str | None
    rollback_started_at_utc: str | None
    completed_at_utc: str | None
    work_db_path: str
    work_db_schema_version: str
    legacy_cursor_snapshot_digest: str | None
    lineage_scope_snapshot_digest: str | None
    validation_status: str
    reason: str | None


@dataclass(frozen=True)
class WalletRpcActivationSeedV1:
    activation_id: str
    chain: str
    wallet_address: str
    commitment: str
    legacy_cursor_signature: str | None
    legacy_cursor_slot: int | None
    expected_stream_id: str
    reconciliation_state: str = "PENDING"
    reconciled_at_utc: str | None = None

    def snapshot_payload(self):
        return {
            "chain": self.chain,
            "wallet_address": self.wallet_address,
            "commitment": self.commitment,
            "legacy_cursor_signature": self.legacy_cursor_signature,
            "legacy_cursor_slot": self.legacy_cursor_slot,
            "expected_stream_id": self.expected_stream_id,
        }


@dataclass(frozen=True)
class WalletRpcActivationLineageScopeV1:
    activation_id: str
    chain: str
    wallet_address: str
    commitment: str
    lineage_id: str
    lineage_state: str
    lineage_expires_at_utc: str
    member_state: str
    bootstrap_complete: bool
    watch_start_slot: int | None
    watch_start_timestamp_utc: str
    legacy_activity_cursor_signature: str | None
    legacy_activity_cursor_slot: int | None
    safe_frontier_kind: str
    expected_stream_id: str
    reconciliation_state: str = "PENDING"
    reconciled_at_utc: str | None = None

    def snapshot_payload(self):
        return {
            "chain": self.chain,
            "wallet_address": self.wallet_address,
            "commitment": self.commitment,
            "lineage_id": self.lineage_id,
            "lineage_state": self.lineage_state,
            "lineage_expires_at_utc": self.lineage_expires_at_utc,
            "member_state": self.member_state,
            "bootstrap_complete": self.bootstrap_complete,
            "watch_start_slot": self.watch_start_slot,
            "watch_start_timestamp_utc": self.watch_start_timestamp_utc,
            "legacy_activity_cursor_signature":
                self.legacy_activity_cursor_signature,
            "legacy_activity_cursor_slot": self.legacy_activity_cursor_slot,
            "safe_frontier_kind": self.safe_frontier_kind,
            "expected_stream_id": self.expected_stream_id,
        }


@dataclass(frozen=True)
class WalletRpcRollbackCursorV1:
    activation_id: str
    chain: str
    wallet_address: str
    commitment: str
    target_signature: str
    target_slot: int
    representative_stream_id: str
    reconciliation_state: str = "PENDING"
    reconciled_at_utc: str | None = None


class WalletRpcModeAuthorityStoreV1:
    """Own the durable mode authority for one campaign state file."""

    def __init__(self, path: str | Path, *, campaign_state_path=None):
        path = Path(path) if str(path) != ":memory:" else path
        if isinstance(path, Path):
            path.parent.mkdir(parents=True, exist_ok=True)
        self.database_path = canonical_work_db_path(path)
        if campaign_state_path is None:
            marker = ".wallet-rpc-mode-v1.sqlite3"
            path_text = str(path)
            inferred = (
                path_text[:-len(marker)] if path_text.endswith(marker)
                else path_text)
            self.campaign_state_path = (
                inferred if inferred == ":memory:" else
                Path(inferred).resolve())
        else:
            self.campaign_state_path = (
                campaign_state_path if str(campaign_state_path) == ":memory:"
                else Path(campaign_state_path).resolve())
        domain_path = (
            ":memory:" if str(self.campaign_state_path) == ":memory:" else
            wallet_rpc_authority_domain_path(self.campaign_state_path))
        if isinstance(domain_path, Path):
            domain_path.parent.mkdir(parents=True, exist_ok=True)
        self.authority_domain_path = canonical_work_db_path(domain_path)
        self._connection = sqlite3.connect(str(path))
        self._connection.row_factory = sqlite3.Row
        self._connection.execute("PRAGMA foreign_keys=ON")
        self._domain_connection = sqlite3.connect(str(domain_path))
        self._domain_connection.row_factory = sqlite3.Row
        try:
            existing = {row[0] for row in self._connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'")}
            if existing - _TABLES:
                raise ValueError(
                    "wallet RPC mode authority requires a dedicated database")
            if existing and existing != _TABLES:
                raise ValueError(
                    "incompatible wallet RPC mode authority DB requires an "
                    "explicit offline migration")
            self._connection.executescript(SCHEMA_SQL)
            domain_tables = {row[0] for row in self._domain_connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'")}
            if domain_tables - {"wallet_rpc_authority_domain_v1"}:
                raise ValueError(
                    "wallet RPC authority domain requires a dedicated database")
            self._domain_connection.executescript(AUTHORITY_DOMAIN_SCHEMA_SQL)
            row = self._connection.execute("""
                SELECT schema_version FROM wallet_rpc_mode_authority_v1
                 WHERE authority_key=?
            """, (AUTHORITY_KEY,)).fetchone()
            if row is not None and row[0] != SCHEMA_VERSION:
                raise ValueError("unsupported wallet RPC mode authority schema")
            self._connection.commit()
            self._domain_connection.commit()
        except Exception:
            self._connection.close()
            self._domain_connection.close()
            raise

    def _raw_authority(self):
        row = self._connection.execute("""
            SELECT a.state,a.active_manifest_id,a.work_db_path,
                   a.work_db_schema_version,a.updated_at_utc,
                   i.campaign_id,i.authority_epoch,i.active_binding_digest,
                   i.authority_domain_id
              FROM wallet_rpc_mode_authority_v1 AS a
              JOIN wallet_rpc_authority_identity_v1 AS i
                ON i.authority_key=a.authority_key
             WHERE a.authority_key=?
        """, (AUTHORITY_KEY,)).fetchone()
        if row is None:
            raise WalletRpcModeTransitionError(
                "wallet RPC mode authority is uninitialized; explicit "
                "pristine legacy bootstrap required")
        return WalletRpcModeAuthorityV1(*row)

    def authority_domain(self):
        row = self._domain_connection.execute("""
            SELECT authority_domain_id,campaign_id,authority_epoch,state,
                   active_manifest_id,active_binding_digest,updated_at_utc
              FROM wallet_rpc_authority_domain_v1 WHERE authority_key=?
        """, (AUTHORITY_KEY,)).fetchone()
        return None if row is None else WalletRpcAuthorityDomainV1(*row)

    def _validate_domain_anchor(self, authority=None):
        authority = self._raw_authority() if authority is None else authority
        anchor = self.authority_domain()
        if anchor is None:
            raise WalletRpcModeTransitionError(
                "wallet RPC authority domain anchor is missing")
        expected = (
            authority.authority_domain_id, authority.campaign_id,
            authority.authority_epoch, authority.state,
            authority.active_manifest_id, authority.active_binding_digest,
            authority.updated_at_utc,
        )
        actual = (
            anchor.authority_domain_id, anchor.campaign_id,
            anchor.authority_epoch, anchor.state,
            anchor.active_manifest_id, anchor.active_binding_digest,
            anchor.updated_at_utc,
        )
        if actual != expected:
            raise WalletRpcModeTransitionError(
                "wallet RPC authority domain rollback or divergence")
        return anchor

    def _mirror_authority_domain_forward(self):
        authority = self._raw_authority()
        anchor = self.authority_domain()
        if anchor is None:
            raise WalletRpcModeTransitionError(
                "wallet RPC authority domain anchor is missing")
        if (anchor.authority_domain_id != authority.authority_domain_id or
                anchor.campaign_id != authority.campaign_id):
            raise WalletRpcModeTransitionError(
                "wallet RPC authority domain identity mismatch")
        if authority.authority_epoch < anchor.authority_epoch:
            raise WalletRpcModeTransitionError(
                "wallet RPC authority sidecar is older than its domain anchor")
        if authority.authority_epoch > anchor.authority_epoch + 1:
            raise WalletRpcModeTransitionError(
                "wallet RPC authority epoch continuity is broken")
        if authority.authority_epoch == anchor.authority_epoch:
            if (authority.state != anchor.state or
                    authority.active_manifest_id != anchor.active_manifest_id or
                    (anchor.active_binding_digest is not None and
                     authority.active_binding_digest !=
                     anchor.active_binding_digest)):
                raise WalletRpcModeTransitionError(
                    "wallet RPC authority changed without an epoch")
        else:
            allowed = {
                ("LEGACY_ACTIVE", "V6_PENDING_ACTIVATION"),
                ("V6_PENDING_ACTIVATION", "V6_ACTIVE"),
                ("V6_PENDING_ACTIVATION", "BLOCKED"),
                ("V6_ACTIVE", "ROLLBACK_PENDING"),
                ("ROLLBACK_PENDING", "LEGACY_ACTIVE"),
            }
            if (anchor.state, authority.state) not in allowed:
                raise WalletRpcModeTransitionError(
                    "wallet RPC authority transition contradicts its anchor")
        with self._domain_connection:
            self._domain_connection.execute("""
                UPDATE wallet_rpc_authority_domain_v1
                   SET authority_epoch=?,state=?,active_manifest_id=?,
                       active_binding_digest=?,updated_at_utc=?
                 WHERE authority_key=?
            """, (
                authority.authority_epoch, authority.state,
                authority.active_manifest_id,
                authority.active_binding_digest, authority.updated_at_utc,
                AUTHORITY_KEY,
            ))
        return self._validate_domain_anchor(authority)

    def initialize_pristine_legacy_authority(self, *, now_utc):
        """Explicitly create or finish a provably pristine legacy anchor."""
        now = utc_timestamp(now_utc)
        authority_row = self._connection.execute("""
            SELECT 1 FROM wallet_rpc_mode_authority_v1 WHERE authority_key=?
        """, (AUTHORITY_KEY,)).fetchone()
        identity_row = self._connection.execute("""
            SELECT 1 FROM wallet_rpc_authority_identity_v1 WHERE authority_key=?
        """, (AUTHORITY_KEY,)).fetchone()
        anchor = self.authority_domain()
        if authority_row is None or identity_row is None:
            if authority_row is not None or identity_row is not None:
                raise WalletRpcModeTransitionError(
                    "wallet RPC authority sidecar is partially initialized")
            if anchor is not None:
                raise WalletRpcModeTransitionError(
                    "wallet RPC authority sidecar is missing while its "
                    "domain anchor exists")
            domain_id = uuid.uuid4().hex
            campaign_id = uuid.uuid4().hex
            with self._connection:
                self._connection.execute("""
                    INSERT INTO wallet_rpc_mode_authority_v1(
                        authority_key,state,updated_at_utc,schema_version)
                    VALUES(?,'LEGACY_ACTIVE',?,?)
                """, (AUTHORITY_KEY, now, SCHEMA_VERSION))
                self._connection.execute("""
                    INSERT INTO wallet_rpc_authority_identity_v1(
                        authority_key,authority_domain_id,campaign_id,
                        created_at_utc,schema_version)
                    VALUES(?,?,?,?,?)
                """, (
                    AUTHORITY_KEY, domain_id, campaign_id, now,
                    SCHEMA_VERSION,
                ))
            authority = self._raw_authority()
        else:
            authority = self._raw_authority()
            if anchor is not None:
                self._validate_domain_anchor(authority)
                return authority
            non_pristine = (
                authority.state != "LEGACY_ACTIVE" or
                authority.authority_epoch != 0 or
                authority.active_manifest_id is not None or
                authority.active_binding_digest is not None or
                self._connection.execute(
                    "SELECT 1 FROM wallet_rpc_activation_manifest_v1 LIMIT 1"
                ).fetchone() is not None)
            if non_pristine:
                raise WalletRpcModeTransitionError(
                    "missing authority anchor cannot be recreated for a "
                    "non-pristine sidecar")
        with self._domain_connection:
            self._domain_connection.execute("""
                INSERT INTO wallet_rpc_authority_domain_v1(
                    authority_key,authority_domain_id,campaign_id,
                    authority_epoch,state,active_manifest_id,
                    active_binding_digest,updated_at_utc,domain_version)
                VALUES(?,?,?,?,?,?,?,?,?)
            """, (
                AUTHORITY_KEY, authority.authority_domain_id,
                authority.campaign_id, authority.authority_epoch,
                authority.state, authority.active_manifest_id,
                authority.active_binding_digest, authority.updated_at_utc,
                AUTHORITY_DOMAIN_VERSION,
            ))
        self._validate_domain_anchor(authority)
        return authority

    def authority(self):
        authority = self._raw_authority()
        self._validate_domain_anchor(authority)
        return authority

    def activation_binding(self, activation_id=None):
        if activation_id is None:
            activation_id = self.authority().active_manifest_id
        if activation_id is None:
            return None
        row = self._connection.execute("""
            SELECT activation_id,campaign_id,functional_set_id,
                   functional_roles_json,work_schema_version,binding_digest,
                   created_at_utc,binding_version
              FROM wallet_rpc_activation_binding_v1
             WHERE activation_id=?
        """, (activation_id,)).fetchone()
        return None if row is None else WalletRpcActivationBindingV1(*row)

    def bind_activation(self, binding):
        if not isinstance(binding, WalletRpcActivationBindingV1):
            raise ValueError("validated wallet RPC activation binding required")
        self._mirror_authority_domain_forward()
        authority = self._raw_authority()
        if (authority.active_manifest_id != binding.activation_id or
                authority.campaign_id != binding.campaign_id or
                binding.binding_version != BINDING_VERSION):
            raise WalletRpcModeTransitionError(
                "wallet RPC binding contradicts campaign authority")
        existing = self.activation_binding(binding.activation_id)
        if existing is not None and existing != binding:
            raise WalletRpcModeTransitionError(
                "wallet RPC activation already has a different binding")
        if (authority.active_binding_digest is not None and
                authority.active_binding_digest != binding.binding_digest):
            raise WalletRpcModeTransitionError(
                "wallet RPC authority binding digest is immutable")
        with self._connection:
            if existing is None:
                self._connection.execute("""
                    INSERT INTO wallet_rpc_activation_binding_v1(
                        activation_id,campaign_id,functional_set_id,
                        functional_roles_json,work_schema_version,
                        binding_digest,created_at_utc,binding_version)
                    VALUES(?,?,?,?,?,?,?,?)
                """, (
                    binding.activation_id, binding.campaign_id,
                    binding.functional_set_id,
                    binding.functional_roles_json,
                    binding.work_schema_version, binding.binding_digest,
                    binding.created_at_utc, binding.binding_version,
                ))
            self._connection.execute("""
                UPDATE wallet_rpc_authority_identity_v1
                   SET active_binding_digest=?
                 WHERE authority_key=? AND (
                    active_binding_digest IS NULL OR
                    active_binding_digest=?)
            """, (
                binding.binding_digest, AUTHORITY_KEY,
                binding.binding_digest,
            ))
        self._mirror_authority_domain_forward()
        return self.activation_binding(binding.activation_id)

    def validate_activation_binding(self, expected):
        if not isinstance(expected, WalletRpcActivationBindingV1):
            raise ValueError("validated wallet RPC activation binding required")
        authority = self.authority()
        actual = self.activation_binding(expected.activation_id)
        if (actual != expected or
                authority.active_manifest_id != expected.activation_id or
                authority.campaign_id != expected.campaign_id or
                authority.active_binding_digest != expected.binding_digest):
            raise WalletRpcModeTransitionError(
                "wallet RPC authority activation binding mismatch")
        return actual

    def get_manifest(self, activation_id=None):
        if activation_id is None:
            activation_id = self.authority().active_manifest_id
        if activation_id is None:
            return None
        row = self._connection.execute("""
            SELECT activation_id,source_mode,target_mode,state,created_at_utc,
                   snapshotted_at_utc,validated_at_utc,activated_at_utc,
                   rollback_started_at_utc,completed_at_utc,work_db_path,
                   work_db_schema_version,legacy_cursor_snapshot_digest,
                   lineage_scope_snapshot_digest,validation_status,reason
              FROM wallet_rpc_activation_manifest_v1 WHERE activation_id=?
        """, (activation_id,)).fetchone()
        return None if row is None else WalletRpcActivationManifestV1(*row)

    def latest_manifest(self):
        row = self._connection.execute("""
            SELECT activation_id FROM wallet_rpc_activation_manifest_v1
             ORDER BY created_at_utc DESC,activation_id DESC LIMIT 1
        """).fetchone()
        return None if row is None else self.get_manifest(row[0])

    def begin_activation(self, *, work_db_path, work_db_schema_version,
                         now_utc):
        path = canonical_work_db_path(work_db_path)
        now = utc_timestamp(now_utc)
        self._mirror_authority_domain_forward()
        authority = self._raw_authority()
        if authority.state in {"V6_PENDING_ACTIVATION", "V6_ACTIVE"}:
            manifest = self.get_manifest()
            if (manifest is None or manifest.work_db_path != path or
                    manifest.work_db_schema_version != work_db_schema_version):
                raise WalletRpcModeTransitionError(
                    "existing wallet RPC activation targets a different work DB")
            return manifest
        if authority.state != "LEGACY_ACTIVE":
            raise WalletRpcModeTransitionError(
                "wallet RPC mode authority is not ready for activation")
        sequence = self._connection.execute("""
            SELECT COUNT(*)+1 FROM wallet_rpc_activation_manifest_v1
        """).fetchone()[0]
        activation_id = _identity(
            SCHEMA_VERSION, "activation", path, sequence, now)
        with self._connection:
            self._connection.execute("""
                INSERT INTO wallet_rpc_activation_manifest_v1(
                    activation_id,source_mode,target_mode,state,created_at_utc,
                    work_db_path,work_db_schema_version,validation_status,
                    schema_version)
                VALUES(?,'legacy','v6','CREATED',?,?,?,'PENDING',?)
            """, (activation_id, now, path, work_db_schema_version,
                  SCHEMA_VERSION))
            self._connection.execute("""
                UPDATE wallet_rpc_mode_authority_v1
                   SET state='V6_PENDING_ACTIVATION',active_manifest_id=?,
                       work_db_path=?,work_db_schema_version=?,updated_at_utc=?
                 WHERE authority_key=?
            """, (activation_id, path, work_db_schema_version, now,
                  AUTHORITY_KEY))
            self._connection.execute("""
                UPDATE wallet_rpc_authority_identity_v1
                   SET authority_epoch=authority_epoch+1
                 WHERE authority_key=?
            """, (AUTHORITY_KEY,))
        self._mirror_authority_domain_forward()
        return self.get_manifest(activation_id)

    def snapshot_activation(self, activation_id, *, seeds, lineage_scopes,
                            now_utc):
        seeds = tuple(sorted(seeds, key=lambda row: (
            row.chain, row.wallet_address, row.commitment)))
        scopes = tuple(sorted(lineage_scopes, key=lambda row: (
            row.chain, row.wallet_address, row.commitment, row.lineage_id)))
        if any(row.activation_id != activation_id for row in seeds + scopes):
            raise ValueError("activation snapshot identity mismatch")
        seed_digest = _digest([row.snapshot_payload() for row in seeds])
        scope_digest = _digest([row.snapshot_payload() for row in scopes])
        manifest = self.get_manifest(activation_id)
        if manifest is None:
            raise ValueError("unknown wallet RPC activation manifest")
        if manifest.state != "CREATED":
            if (manifest.legacy_cursor_snapshot_digest != seed_digest or
                    manifest.lineage_scope_snapshot_digest != scope_digest):
                raise WalletRpcModeTransitionError(
                    "legacy state changed after the activation snapshot")
            return manifest
        now = utc_timestamp(now_utc)
        with self._connection:
            for row in seeds:
                self._connection.execute("""
                    INSERT INTO wallet_rpc_activation_seed_v1(
                        activation_id,chain,wallet_address,commitment,
                        legacy_cursor_signature,legacy_cursor_slot,
                        expected_stream_id,schema_version)
                    VALUES(?,?,?,?,?,?,?,?)
                """, (row.activation_id, row.chain, row.wallet_address,
                      row.commitment, row.legacy_cursor_signature,
                      row.legacy_cursor_slot, row.expected_stream_id,
                      SCHEMA_VERSION))
            for row in scopes:
                self._connection.execute("""
                    INSERT INTO wallet_rpc_activation_lineage_scope_v1(
                        activation_id,chain,wallet_address,commitment,
                        lineage_id,lineage_state,lineage_expires_at_utc,
                        member_state,bootstrap_complete,
                        watch_start_slot,watch_start_timestamp_utc,
                        legacy_activity_cursor_signature,
                        legacy_activity_cursor_slot,safe_frontier_kind,
                        expected_stream_id,schema_version)
                    VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                """, (row.activation_id, row.chain, row.wallet_address,
                      row.commitment, row.lineage_id, row.lineage_state,
                      row.lineage_expires_at_utc, row.member_state,
                      int(row.bootstrap_complete), row.watch_start_slot,
                      row.watch_start_timestamp_utc,
                      row.legacy_activity_cursor_signature,
                      row.legacy_activity_cursor_slot,
                      row.safe_frontier_kind, row.expected_stream_id,
                      SCHEMA_VERSION))
            self._connection.execute("""
                UPDATE wallet_rpc_activation_manifest_v1
                   SET state='SNAPSHOTTED',snapshotted_at_utc=?,
                       legacy_cursor_snapshot_digest=?,
                       lineage_scope_snapshot_digest=?
                 WHERE activation_id=?
            """, (now, seed_digest, scope_digest, activation_id))
        return self.get_manifest(activation_id)

    def list_activation_seeds(self, activation_id):
        rows = self._connection.execute("""
            SELECT activation_id,chain,wallet_address,commitment,
                   legacy_cursor_signature,legacy_cursor_slot,
                   expected_stream_id,reconciliation_state,reconciled_at_utc
              FROM wallet_rpc_activation_seed_v1 WHERE activation_id=?
             ORDER BY chain,wallet_address,commitment
        """, (activation_id,))
        return tuple(WalletRpcActivationSeedV1(*row) for row in rows)

    def list_activation_lineage_scopes(self, activation_id):
        rows = self._connection.execute("""
            SELECT activation_id,chain,wallet_address,commitment,lineage_id,
                   lineage_state,lineage_expires_at_utc,
                   member_state,bootstrap_complete,watch_start_slot,
                   watch_start_timestamp_utc,legacy_activity_cursor_signature,
                   legacy_activity_cursor_slot,safe_frontier_kind,
                   expected_stream_id,reconciliation_state,reconciled_at_utc
              FROM wallet_rpc_activation_lineage_scope_v1
             WHERE activation_id=?
             ORDER BY chain,wallet_address,commitment,lineage_id
        """, (activation_id,))
        return tuple(WalletRpcActivationLineageScopeV1(
            row[0], row[1], row[2], row[3], row[4], row[5], row[6],
            row[7], bool(row[8]), *row[9:]) for row in rows)

    def begin_reconciliation(self, activation_id):
        manifest = self.get_manifest(activation_id)
        if manifest.state == "SNAPSHOTTED":
            with self._connection:
                self._connection.execute("""
                    UPDATE wallet_rpc_activation_manifest_v1
                       SET state='RECONCILING' WHERE activation_id=?
                """, (activation_id,))
        elif manifest.state not in {"RECONCILING", "VALIDATED", "ACTIVE"}:
            raise WalletRpcModeTransitionError(
                "activation manifest is not ready for reconciliation")
        return self.get_manifest(activation_id)

    def mark_seed_reconciled(self, activation_id, *, chain, wallet_address,
                             commitment, now_utc):
        self._mark_reconciled(
            "wallet_rpc_activation_seed_v1", activation_id,
            ("chain", "wallet_address", "commitment"),
            (chain, wallet_address, commitment), now_utc)

    def mark_lineage_scope_reconciled(
            self, activation_id, *, chain, wallet_address, commitment,
            lineage_id, now_utc):
        self._mark_reconciled(
            "wallet_rpc_activation_lineage_scope_v1", activation_id,
            ("chain", "wallet_address", "commitment", "lineage_id"),
            (chain, wallet_address, commitment, lineage_id), now_utc)

    def _mark_reconciled(self, table, activation_id, columns, values, now_utc):
        where = " AND ".join(f"{column}=?" for column in columns)
        now = utc_timestamp(now_utc)
        with self._connection:
            cursor = self._connection.execute(f"""
                UPDATE {table}
                   SET reconciliation_state='READY',
                       reconciled_at_utc=COALESCE(reconciled_at_utc,?)
                 WHERE activation_id=? AND {where}
            """, (now, activation_id, *values))
            if cursor.rowcount != 1:
                raise ValueError("unknown wallet RPC activation snapshot row")

    def mark_activation_validated(self, activation_id, *, now_utc):
        manifest = self.get_manifest(activation_id)
        if manifest.state == "VALIDATED":
            return manifest
        if manifest.state != "RECONCILING":
            raise WalletRpcModeTransitionError(
                "activation manifest is not reconciling")
        pending = self._connection.execute("""
            SELECT (
                SELECT COUNT(*) FROM wallet_rpc_activation_seed_v1
                 WHERE activation_id=? AND reconciliation_state<>'READY'
            ) + (
                SELECT COUNT(*) FROM wallet_rpc_activation_lineage_scope_v1
                 WHERE activation_id=? AND reconciliation_state<>'READY'
            )
        """, (activation_id, activation_id)).fetchone()[0]
        if pending:
            raise WalletRpcModeTransitionError(
                "activation reconciliation is incomplete")
        now = utc_timestamp(now_utc)
        with self._connection:
            self._connection.execute("""
                UPDATE wallet_rpc_activation_manifest_v1
                   SET state='VALIDATED',validation_status='VALIDATED',
                       validated_at_utc=? WHERE activation_id=?
            """, (now, activation_id))
        return self.get_manifest(activation_id)

    def activate_v6(self, activation_id, *, now_utc):
        self._mirror_authority_domain_forward()
        manifest = self.get_manifest(activation_id)
        if manifest.state == "ACTIVE" and self.authority().state == "V6_ACTIVE":
            return manifest
        if manifest.state != "VALIDATED":
            raise WalletRpcModeTransitionError(
                "wallet RPC activation is not validated")
        binding = self.activation_binding(activation_id)
        authority = self.authority()
        if (binding is None or
                authority.active_binding_digest != binding.binding_digest):
            raise WalletRpcModeTransitionError(
                "wallet RPC activation binding is incomplete")
        now = utc_timestamp(now_utc)
        with self._connection:
            self._connection.execute("""
                UPDATE wallet_rpc_activation_manifest_v1
                   SET state='ACTIVE',activated_at_utc=? WHERE activation_id=?
            """, (now, activation_id))
            self._connection.execute("""
                UPDATE wallet_rpc_mode_authority_v1
                   SET state='V6_ACTIVE',updated_at_utc=?
                 WHERE authority_key=? AND active_manifest_id=?
            """, (now, AUTHORITY_KEY, activation_id))
            self._connection.execute("""
                UPDATE wallet_rpc_authority_identity_v1
                   SET authority_epoch=authority_epoch+1
                 WHERE authority_key=?
            """, (AUTHORITY_KEY,))
        self._mirror_authority_domain_forward()
        return self.get_manifest(activation_id)

    def block_activation(self, activation_id, *, reason, now_utc):
        self._mirror_authority_domain_forward()
        if not isinstance(reason, str) or not reason.strip():
            raise ValueError("activation block reason required")
        manifest = self.get_manifest(activation_id)
        if manifest is None:
            raise ValueError("unknown wallet RPC activation manifest")
        if manifest.state == "BLOCKED":
            if manifest.reason != reason:
                raise WalletRpcModeTransitionError(
                    "activation is already blocked for a different reason")
            return manifest
        if manifest.state not in {
                "CREATED", "SNAPSHOTTED", "RECONCILING", "VALIDATED"}:
            raise WalletRpcModeTransitionError(
                "active or rollback manifest cannot be activation-blocked")
        now = utc_timestamp(now_utc)
        with self._connection:
            self._connection.execute("""
                UPDATE wallet_rpc_activation_manifest_v1
                   SET state='BLOCKED',validation_status='BLOCKED',reason=?
                 WHERE activation_id=?
            """, (reason, activation_id))
            self._connection.execute("""
                UPDATE wallet_rpc_mode_authority_v1
                   SET state='BLOCKED',updated_at_utc=?
                 WHERE authority_key=? AND active_manifest_id=?
            """, (now, AUTHORITY_KEY, activation_id))
            self._connection.execute("""
                UPDATE wallet_rpc_authority_identity_v1
                   SET authority_epoch=authority_epoch+1
                 WHERE authority_key=?
            """, (AUTHORITY_KEY,))
        self._mirror_authority_domain_forward()
        return self.get_manifest(activation_id)

    def begin_rollback(self, activation_id, *, cursors, now_utc):
        self._mirror_authority_domain_forward()
        manifest = self.get_manifest(activation_id)
        authority = self.authority()
        if authority.state == "ROLLBACK_PENDING":
            return manifest
        if authority.state != "V6_ACTIVE" or manifest.state != "ACTIVE":
            raise WalletRpcModeTransitionError(
                "V6 is not authoritative for rollback")
        cursors = tuple(sorted(cursors, key=lambda row: (
            row.chain, row.wallet_address, row.commitment)))
        if any(row.activation_id != activation_id for row in cursors):
            raise ValueError("rollback cursor activation mismatch")
        now = utc_timestamp(now_utc)
        with self._connection:
            for row in cursors:
                self._connection.execute("""
                    INSERT INTO wallet_rpc_rollback_cursor_v1(
                        activation_id,chain,wallet_address,commitment,
                        target_signature,target_slot,representative_stream_id,
                        schema_version)
                    VALUES(?,?,?,?,?,?,?,?)
                """, (row.activation_id, row.chain, row.wallet_address,
                      row.commitment, row.target_signature, row.target_slot,
                      row.representative_stream_id, SCHEMA_VERSION))
            self._connection.execute("""
                UPDATE wallet_rpc_activation_manifest_v1
                   SET state='ROLLBACK_PENDING',rollback_started_at_utc=?
                 WHERE activation_id=?
            """, (now, activation_id))
            self._connection.execute("""
                UPDATE wallet_rpc_mode_authority_v1
                   SET state='ROLLBACK_PENDING',updated_at_utc=?
                 WHERE authority_key=?
            """, (now, AUTHORITY_KEY))
            self._connection.execute("""
                UPDATE wallet_rpc_authority_identity_v1
                   SET authority_epoch=authority_epoch+1
                 WHERE authority_key=?
            """, (AUTHORITY_KEY,))
        self._mirror_authority_domain_forward()
        return self.get_manifest(activation_id)

    def list_rollback_cursors(self, activation_id):
        rows = self._connection.execute("""
            SELECT activation_id,chain,wallet_address,commitment,
                   target_signature,target_slot,representative_stream_id,
                   reconciliation_state,reconciled_at_utc
              FROM wallet_rpc_rollback_cursor_v1 WHERE activation_id=?
             ORDER BY chain,wallet_address,commitment
        """, (activation_id,))
        return tuple(WalletRpcRollbackCursorV1(*row) for row in rows)

    def mark_rollback_cursor_reconciled(
            self, activation_id, *, chain, wallet_address, commitment,
            now_utc):
        self._mark_reconciled(
            "wallet_rpc_rollback_cursor_v1", activation_id,
            ("chain", "wallet_address", "commitment"),
            (chain, wallet_address, commitment), now_utc)

    def complete_rollback(self, activation_id, *, now_utc):
        self._mirror_authority_domain_forward()
        manifest = self.get_manifest(activation_id)
        if (manifest.state == "ROLLED_BACK" and
                self.authority().state == "LEGACY_ACTIVE"):
            return manifest
        if (manifest.state != "ROLLBACK_PENDING" or
                self.authority().state != "ROLLBACK_PENDING"):
            raise WalletRpcModeTransitionError(
                "wallet RPC rollback is not pending")
        pending = self._connection.execute("""
            SELECT COUNT(*) FROM wallet_rpc_rollback_cursor_v1
             WHERE activation_id=? AND reconciliation_state<>'READY'
        """, (activation_id,)).fetchone()[0]
        if pending:
            raise WalletRpcModeTransitionError(
                "wallet RPC rollback reconciliation is incomplete")
        now = utc_timestamp(now_utc)
        with self._connection:
            self._connection.execute("""
                UPDATE wallet_rpc_activation_manifest_v1
                   SET state='ROLLED_BACK',completed_at_utc=?
                 WHERE activation_id=?
            """, (now, activation_id))
            self._connection.execute("""
                UPDATE wallet_rpc_mode_authority_v1
                   SET state='LEGACY_ACTIVE',active_manifest_id=NULL,
                       work_db_path=NULL,work_db_schema_version=NULL,
                       updated_at_utc=? WHERE authority_key=?
            """, (now, AUTHORITY_KEY))
            self._connection.execute("""
                UPDATE wallet_rpc_authority_identity_v1
                   SET authority_epoch=authority_epoch+1,
                       active_binding_digest=NULL
                 WHERE authority_key=?
            """, (AUTHORITY_KEY,))
        self._mirror_authority_domain_forward()
        return self.get_manifest(activation_id)

    def table_names(self):
        return frozenset(row[0] for row in self._connection.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"))

    def close(self):
        self._connection.close()
        self._domain_connection.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
