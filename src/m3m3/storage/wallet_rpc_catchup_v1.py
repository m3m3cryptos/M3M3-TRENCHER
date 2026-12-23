"""Persistent, restart-safe state for bounded wallet RPC catch-up V6.1.

This module owns an isolated SQLite database.  It does not perform RPC, run a
scheduler, update the legacy activity cursor, or execute functional effects.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime
import hashlib
import json
import math
from pathlib import Path
import re
import sqlite3

from m3m3.events.solana_transaction_v1 import solana_address, solana_signature
from m3m3.events.solana_wallet_activity_v1 import COMMITMENTS, SolanaWalletActivityCursorV1
from m3m3.events.wallet_v1 import utc_timestamp
from m3m3.storage.sqlite_bounded_v1 import bounded_chunks_v1, placeholders_v1
from m3m3.storage.wallet_rpc_binding_v1 import (
    BINDING_VERSION, WalletRpcActivationBindingV1,
)
from m3m3.storage.functional_effect_receipt_v1 import (
    FunctionalEffectProvenanceV1, FunctionalEffectReceiptV1,
)
from m3m3.storage.prospective_campaign_v1 import (
    require_campaign_maintenance_authority,
)


SCHEMA_VERSION = "m3m3-wallet-rpc-catchup/v4"
DEFAULT_FILENAME = "wallet_rpc_work_v1.sqlite3"
STREAM_PURPOSES = frozenset({"SEED", "LINEAGE_BOOTSTRAP", "LINEAGE_LIVE"})
STREAM_STATES = frozenset({"IDLE", "SCANNING", "SEALED", "DRAINING", "BLOCKED"})
GENERATION_STATES = frozenset({"SCANNING", "SEALED", "DRAINING", "COMMITTED", "BLOCKED"})
GENERATION_SEAL_REASONS = frozenset({
    "LOW_BOUNDARY_REACHED", "PROVIDER_EXHAUSTED",
    "SLOT_BOUNDARY_REACHED", "TIME_BOUNDARY_REACHED",
    "FROM_NOW_ACTIVATION_FENCE",
})
ACTIVATION_PROOF_KINDS = frozenset({
    "FROM_NOW_PENDING_HEAD",
    "FROM_NOW_EMPTY_HEAD",
    "FROM_NOW_NONEMPTY_HEAD",
    "FROM_NOW_RECOVERED_FENCE",
})
ACTIVATION_PROOF_CONFIDENCES = frozenset({
    "LOCAL_DURABLE_FENCE", "PROVIDER_ASSUMED",
})
BOUNDARY_PROOF_KINDS = frozenset({
    "EXPLICIT_SIGNATURE_BOUNDARY",
    "EXPLICIT_SLOT_BOUNDARY",
    "EXPLICIT_TIME_BOUNDARY",
    "EMPTY_UNTIL_RESPONSE",
    "EMPTY_PROVIDER_EXHAUSTION",
    "FROM_NOW_ACTIVATION_FENCE_EXHAUSTION",
})
BOUNDARY_PROOF_CONFIDENCES = frozenset({"VERIFIED", "PROVIDER_ASSUMED"})
AUTHORITY_POLICIES = frozenset({"SHADOW", "AUTHORITATIVE"})
OBLIGATION_KINDS = frozenset({"ACTIVITY", "SEED_TRADE", "LINEAGE"})
OBLIGATION_LANES = frozenset({"LIVE", "BACKLOG"})
OBLIGATION_STATES = frozenset({"PENDING", "RETRY_WAIT", "DONE", "BLOCKED"})
ADMISSION_STATES = frozenset({"NORMAL", "THROTTLED", "PAUSED"})
ADMISSION_STATE_VERSION = "m3m3-wallet-rpc-admission/v1"
ADMISSION_SCHEDULER_PREFIX = "wallet-rpc-admission-v1:"

VERIFIED_BOUNDARY_PROOF_KINDS = frozenset({
    "EXPLICIT_SIGNATURE_BOUNDARY",
    "EXPLICIT_SLOT_BOUNDARY",
    "EXPLICIT_TIME_BOUNDARY",
})
PROVIDER_ASSUMED_BOUNDARY_PROOF_KINDS = frozenset({
    "EMPTY_UNTIL_RESPONSE",
    "EMPTY_PROVIDER_EXHAUSTION",
    "FROM_NOW_ACTIVATION_FENCE_EXHAUSTION",
})

# This catalog is both the Python contract and the seed for the immutable
# SQLite relation referenced by every completed obligation.  The existing
# functional processors already emit these codes; V6 merely makes their
# kind-specific meaning durable instead of accepting arbitrary text.
COMPLETION_CODE_CATALOG = (
    ("ACTIVITY", "OBSERVED", "EFFECT_APPLIED", 1),
    ("SEED_TRADE", "TRADE", "EFFECT_APPLIED", 1),
    ("SEED_TRADE", "NO_CANDIDATE", "CLASSIFIED_NO_EFFECT", 0),
    ("SEED_TRADE", "AMBIGUOUS", "CLASSIFIED_NO_EFFECT", 0),
    ("SEED_TRADE", "CLASSIFIER_UNKNOWN", "CLASSIFIED_NO_EFFECT", 0),
    ("SEED_TRADE", "FAILED_TRANSACTION", "CLASSIFIED_NO_EFFECT", 0),
    ("SEED_TRADE", "WALLET_NOT_SIGNER", "CLASSIFIED_NO_EFFECT", 0),
    ("LINEAGE", "PROCESSED", "FUNCTIONAL_PROCESSING_COMPLETE", 0),
    ("LINEAGE", "LINEAGE_BLOCK_TIME_UNAVAILABLE", "SCOPE_NOOP", 0),
    ("LINEAGE", "LINEAGE_BEFORE_WATCH_START_SLOT", "SCOPE_NOOP", 0),
    ("LINEAGE", "LINEAGE_BEFORE_WATCH_START_TIME", "SCOPE_NOOP", 0),
    ("LINEAGE", "LINEAGE_AFTER_EXPIRY", "SCOPE_NOOP", 0),
    ("LINEAGE", "LINEAGE_EXPIRED_WITHOUT_DURABLE_ADMISSION", "SCOPE_NOOP", 0),
    ("LINEAGE", "LINEAGE_FUNCTIONAL_SCOPE_CLOSED", "SCOPE_NOOP", 0),
)
COMPLETION_CODES_BY_KIND = {
    kind: frozenset(code for row_kind, code, _semantic_class, _requires_effects
                    in COMPLETION_CODE_CATALOG if row_kind == kind)
    for kind in OBLIGATION_KINDS
}

_FUNCTIONAL_ROLE_BY_EFFECT_KIND = {
    "ACTIVITY_OBSERVATION": "activity",
    "CANONICAL_TRADE": "trades",
    "CANONICAL_TRANSFER": "transfers",
    "MARKET_WATCH_TRIGGER": "market_watch",
    "LINEAGE_ROOT": "lineage",
    "LINEAGE_MEMBER": "lineage",
    "LINEAGE_BALANCE": "lineage",
    "LINEAGE_STATE_TRANSITION": "lineage",
}
_GLOBAL_EFFECT_KINDS = frozenset({
    "ACTIVITY_OBSERVATION", "CANONICAL_TRADE", "CANONICAL_TRANSFER",
    "MARKET_WATCH_TRIGGER",
})
_EFFECT_KINDS_BY_OBLIGATION = {
    "ACTIVITY": frozenset({"ACTIVITY_OBSERVATION"}),
    "SEED_TRADE": frozenset({
        "CANONICAL_TRADE", "MARKET_WATCH_TRIGGER", "LINEAGE_ROOT",
        "LINEAGE_BALANCE",
    }),
    "LINEAGE": frozenset({
        "CANONICAL_TRADE", "CANONICAL_TRANSFER", "MARKET_WATCH_TRIGGER",
        "LINEAGE_MEMBER", "LINEAGE_BALANCE", "LINEAGE_STATE_TRANSITION",
    }),
}
_PRIMARY_EFFECT_BY_OBLIGATION = {
    "ACTIVITY": ("activity", "ACTIVITY_OBSERVATION"),
    "SEED_TRADE": ("trades", "CANONICAL_TRADE"),
}


def _canonical_wallets_json(wallets):
    return json.dumps(
        list(wallets), ensure_ascii=False, separators=(",", ":"))


def _receipt_role(receipt):
    return getattr(receipt, "role", getattr(receipt, "functional_role", None))


def _receipt_binding_key(receipt):
    provenance = receipt.provenance
    if provenance is None:
        raise WalletRpcCatchupStateError(
            "FUNCTIONAL_RECEIPT_PROVENANCE_CONTRADICTION: functional "
            "receipt has no evidence provenance")
    return (
        _receipt_role(receipt), receipt.database_instance_id,
        receipt.receipt_sequence, receipt.receipt_hash, receipt.effect_kind,
        provenance.source_chain, provenance.source_signature,
        _canonical_wallets_json(provenance.source_wallets),
        provenance.source_scope_key,
    )


def _receipt_belongs_to_obligation(receipt, obligation):
    provenance = receipt.provenance
    if provenance is None:
        return False
    role = _receipt_role(receipt)
    if _FUNCTIONAL_ROLE_BY_EFFECT_KIND.get(receipt.effect_kind) != role:
        return False
    if receipt.effect_kind not in _EFFECT_KINDS_BY_OBLIGATION[obligation.kind]:
        return False
    if (provenance.source_chain != obligation.chain or
            provenance.source_signature != obligation.signature or
            obligation.wallet_address not in provenance.source_wallets):
        return False
    if receipt.effect_kind in _GLOBAL_EFFECT_KINDS:
        return provenance.source_scope_key is None
    if provenance.source_scope_key is None:
        return False
    return (obligation.kind != "LINEAGE" or
            provenance.source_scope_key == obligation.scope_key)

_TABLES = {
    "wallet_rpc_schema_metadata_v1",
    "wallet_rpc_activation_binding_v1",
    "wallet_rpc_discovery_stream_v1",
    "wallet_rpc_generation_v1",
    "wallet_rpc_signature_v1",
    "wallet_rpc_generation_signature_v1",
    "wallet_rpc_discovery_page_v1",
    "wallet_rpc_obligation_v1",
    "wallet_rpc_obligation_required_receipt_v1",
    "wallet_rpc_completion_code_v1",
    "wallet_rpc_boundary_proof_promotion_v1",
    "wallet_rpc_scheduler_state_v1",
}

_TRIGGERS = frozenset({
    "wrab_no_update", "wrab_no_delete", "wrsm_no_update",
    "wrsm_no_delete", "wrg_insert_scanning_only",
    "wrg_insert_contiguous_boundary", "wrg_valid_state_transition",
    "wrg_seal_requires_complete_discovery",
    "wrg_commit_requires_complete_obligations", "wrg_identity_immutable",
    "wrg_sealed_boundary_immutable", "wrbp_valid_insert",
    "wrbp_immutable", "wrbp_no_delete", "wrg_count_immutable_after_seal",
    "wrgs_increment_discovered_count", "wrgs_immutable", "wrgs_no_delete",
    "wrdp_no_insert_after_seal", "wrdp_immutable", "wrdp_no_delete",
    "wrsig_discovery_identity_immutable", "wrsig_no_delete",
    "wrgs_no_insert_after_seal", "wrgs_matches_generation_stream",
    "wro_identity_immutable", "wro_no_delete", "wrcc_no_insert",
    "wrcc_no_update", "wrcc_no_delete", "wrs_scan_checkpoint_is_queued",
    "wrs_identity_immutable", "wrs_activation_proof_immutable",
    "wrs_empty_observation_count_monotonic",
    "wrs_discovered_watermark_requires_seal", "wro_no_insert_after_seal",
    "wro_matches_generation_stream", "wro_valid_state_transition",
    "wro_completion_code_immutable", "wro_completion_code_semantic_insert",
    "wro_completion_code_semantic_update",
    "wror_immutable", "wror_no_delete", "wror_no_insert_after_done",
    "wror_matches_obligation_provenance",
    "wro_done_requires_receipt_insert", "wro_done_requires_receipt_update",
    "wrs_processed_watermark_requires_commit",
})


SCHEMA_SQL = """
PRAGMA foreign_keys=ON;

CREATE TABLE IF NOT EXISTS wallet_rpc_schema_metadata_v1 (
    metadata_key TEXT PRIMARY KEY CHECK(metadata_key='schema'),
    schema_version TEXT NOT NULL
        CHECK(schema_version='m3m3-wallet-rpc-catchup/v4'),
    created_at_utc TEXT NOT NULL
);

INSERT INTO wallet_rpc_schema_metadata_v1(
    metadata_key,schema_version,created_at_utc)
VALUES('schema','m3m3-wallet-rpc-catchup/v4',
       strftime('%Y-%m-%dT%H:%M:%fZ','now'));

CREATE TABLE IF NOT EXISTS wallet_rpc_activation_binding_v1 (
    binding_key TEXT PRIMARY KEY CHECK(binding_key='activation'),
    activation_id TEXT NOT NULL,
    campaign_id TEXT NOT NULL,
    functional_set_id TEXT NOT NULL CHECK(length(functional_set_id)=64),
    functional_roles_json TEXT NOT NULL,
    work_schema_version TEXT NOT NULL
        CHECK(work_schema_version='m3m3-wallet-rpc-catchup/v4'),
    binding_digest TEXT NOT NULL UNIQUE CHECK(length(binding_digest)=64),
    created_at_utc TEXT NOT NULL,
    binding_version TEXT NOT NULL
        CHECK(binding_version='m3m3-wallet-rpc-activation-binding/v1')
);

CREATE TRIGGER IF NOT EXISTS wrab_no_update
BEFORE UPDATE ON wallet_rpc_activation_binding_v1
BEGIN
    SELECT RAISE(ABORT,'wallet RPC activation binding is immutable');
END;

CREATE TRIGGER IF NOT EXISTS wrab_no_delete
BEFORE DELETE ON wallet_rpc_activation_binding_v1
BEGIN
    SELECT RAISE(ABORT,'wallet RPC activation binding is immutable');
END;

CREATE TRIGGER IF NOT EXISTS wrsm_no_update
BEFORE UPDATE ON wallet_rpc_schema_metadata_v1
BEGIN
    SELECT RAISE(ABORT,'wallet RPC schema metadata is immutable');
END;

CREATE TRIGGER IF NOT EXISTS wrsm_no_delete
BEFORE DELETE ON wallet_rpc_schema_metadata_v1
BEGIN
    SELECT RAISE(ABORT,'wallet RPC schema metadata is immutable');
END;

CREATE TABLE IF NOT EXISTS wallet_rpc_discovery_stream_v1 (
    stream_id TEXT PRIMARY KEY,
    chain TEXT NOT NULL,
    wallet_address TEXT NOT NULL,
    commitment TEXT NOT NULL CHECK(commitment IN ('confirmed','finalized')),
    purpose TEXT NOT NULL CHECK(purpose IN ('SEED','LINEAGE_BOOTSTRAP','LINEAGE_LIVE')),
    scope_key TEXT NOT NULL DEFAULT '',
    state TEXT NOT NULL CHECK(state IN ('IDLE','SCANNING','SEALED','DRAINING','BLOCKED')),
    processed_high_signature TEXT,
    processed_high_slot INTEGER CHECK(processed_high_slot IS NULL OR processed_high_slot >= 0),
    discovered_high_signature TEXT,
    discovered_high_slot INTEGER CHECK(discovered_high_slot IS NULL OR discovered_high_slot >= 0),
    scan_before_signature TEXT,
    scan_high_signature TEXT,
    scan_high_slot INTEGER CHECK(scan_high_slot IS NULL OR scan_high_slot >= 0),
    boundary_signature TEXT,
    boundary_slot INTEGER CHECK(boundary_slot IS NULL OR boundary_slot >= 0),
    boundary_time_utc TEXT,
    activation_proof_kind TEXT CHECK(
        activation_proof_kind IS NULL OR
        activation_proof_kind IN (
            'FROM_NOW_PENDING_HEAD','FROM_NOW_EMPTY_HEAD',
            'FROM_NOW_NONEMPTY_HEAD','FROM_NOW_RECOVERED_FENCE')),
    activation_proof_confidence TEXT CHECK(
        activation_proof_confidence IS NULL OR
        activation_proof_confidence IN (
            'LOCAL_DURABLE_FENCE','PROVIDER_ASSUMED')),
    activation_fence_at_utc TEXT,
    activation_observed_at_utc TEXT,
    empty_head_observation_count INTEGER NOT NULL DEFAULT 0
        CHECK(empty_head_observation_count >= 0),
    generation_number INTEGER NOT NULL DEFAULT 0 CHECK(generation_number >= 0),
    updated_at_utc TEXT NOT NULL,
    schema_version TEXT NOT NULL CHECK(schema_version='m3m3-wallet-rpc-catchup/v4'),
    UNIQUE(chain,wallet_address,commitment,purpose,scope_key),
    CHECK((processed_high_signature IS NULL) = (processed_high_slot IS NULL)),
    CHECK((discovered_high_signature IS NULL) = (discovered_high_slot IS NULL)),
    CHECK((scan_high_signature IS NULL) = (scan_high_slot IS NULL)),
    CHECK(
        (activation_proof_kind IS NULL AND
         activation_proof_confidence IS NULL AND
         activation_fence_at_utc IS NULL AND
         activation_observed_at_utc IS NULL AND
         empty_head_observation_count=0) OR
        (activation_proof_kind='FROM_NOW_EMPTY_HEAD' AND
         activation_proof_confidence='PROVIDER_ASSUMED' AND
         activation_fence_at_utc IS NOT NULL AND
         activation_observed_at_utc IS NOT NULL AND
         empty_head_observation_count>=1) OR
        (activation_proof_kind='FROM_NOW_PENDING_HEAD' AND
         activation_proof_confidence='LOCAL_DURABLE_FENCE' AND
         activation_fence_at_utc IS NOT NULL AND
         activation_observed_at_utc IS NULL AND
         empty_head_observation_count=0 AND
         processed_high_signature IS NULL AND
         discovered_high_signature IS NULL) OR
        (activation_proof_kind='FROM_NOW_NONEMPTY_HEAD' AND
         activation_proof_confidence='PROVIDER_ASSUMED' AND
         activation_fence_at_utc IS NOT NULL AND
         activation_observed_at_utc IS NOT NULL AND
         empty_head_observation_count=0 AND
         processed_high_signature IS NOT NULL) OR
        (activation_proof_kind='FROM_NOW_RECOVERED_FENCE' AND
         activation_proof_confidence='PROVIDER_ASSUMED' AND
         activation_fence_at_utc IS NOT NULL AND
         activation_observed_at_utc IS NOT NULL AND
         empty_head_observation_count=0 AND
         discovered_high_signature IS NOT NULL)
    )
);

CREATE TABLE IF NOT EXISTS wallet_rpc_generation_v1 (
    generation_id TEXT PRIMARY KEY,
    stream_id TEXT NOT NULL REFERENCES wallet_rpc_discovery_stream_v1(stream_id),
    generation_number INTEGER NOT NULL CHECK(generation_number >= 1),
    low_boundary_signature TEXT,
    high_signature TEXT,
    high_slot INTEGER CHECK(high_slot IS NULL OR high_slot >= 0),
    state TEXT NOT NULL CHECK(state IN ('SCANNING','SEALED','DRAINING','COMMITTED','BLOCKED')),
    discovered_count INTEGER NOT NULL DEFAULT 0 CHECK(discovered_count >= 0),
    created_at_utc TEXT NOT NULL,
    sealed_at_utc TEXT,
    seal_reason TEXT CHECK(seal_reason IS NULL OR seal_reason IN (
        'LOW_BOUNDARY_REACHED','PROVIDER_EXHAUSTED',
        'SLOT_BOUNDARY_REACHED','TIME_BOUNDARY_REACHED',
        'FROM_NOW_ACTIVATION_FENCE')),
    boundary_proof_kind TEXT CHECK(boundary_proof_kind IS NULL OR
        boundary_proof_kind IN (
            'EXPLICIT_SIGNATURE_BOUNDARY','EXPLICIT_SLOT_BOUNDARY',
            'EXPLICIT_TIME_BOUNDARY','EMPTY_UNTIL_RESPONSE',
            'EMPTY_PROVIDER_EXHAUSTION',
            'FROM_NOW_ACTIVATION_FENCE_EXHAUSTION')),
    boundary_proof_confidence TEXT CHECK(
        boundary_proof_confidence IS NULL OR
        boundary_proof_confidence IN ('VERIFIED','PROVIDER_ASSUMED')),
    boundary_proof_page_id TEXT
        REFERENCES wallet_rpc_discovery_page_v1(page_id),
    committed_at_utc TEXT,
    schema_version TEXT NOT NULL CHECK(schema_version='m3m3-wallet-rpc-catchup/v4'),
    UNIQUE(stream_id,generation_number),
    CHECK((high_signature IS NULL) = (high_slot IS NULL)),
    CHECK(state='SCANNING' OR state='BLOCKED' OR high_signature IS NOT NULL),
    CHECK((state='COMMITTED') = (committed_at_utc IS NOT NULL)),
    CHECK(state IN ('SCANNING','BLOCKED') OR seal_reason IS NOT NULL),
    CHECK(
        (boundary_proof_kind IS NULL AND
         boundary_proof_confidence IS NULL AND
         boundary_proof_page_id IS NULL) OR
        (boundary_proof_kind IS NOT NULL AND
         boundary_proof_confidence IS NOT NULL AND
         boundary_proof_page_id IS NOT NULL)
    )
);

CREATE UNIQUE INDEX IF NOT EXISTS wrg_one_scanning_stream
    ON wallet_rpc_generation_v1(stream_id) WHERE state='SCANNING';
CREATE INDEX IF NOT EXISTS wrg_stream_state
    ON wallet_rpc_generation_v1(stream_id,state,generation_number);

CREATE TABLE IF NOT EXISTS wallet_rpc_signature_v1 (
    chain TEXT NOT NULL,
    commitment TEXT NOT NULL CHECK(commitment IN ('confirmed','finalized')),
    signature TEXT NOT NULL,
    slot INTEGER NOT NULL CHECK(slot >= 0),
    block_time INTEGER CHECK(block_time IS NULL OR block_time >= 0),
    transaction_index INTEGER CHECK(transaction_index IS NULL OR transaction_index >= 0),
    discovered_at_utc TEXT NOT NULL,
    last_rpc_attempt_at_utc TEXT,
    last_hydrated_at_utc TEXT,
    rpc_attempt_count INTEGER NOT NULL DEFAULT 0 CHECK(rpc_attempt_count >= 0),
    next_attempt_at_utc TEXT,
    last_error_code TEXT,
    schema_version TEXT NOT NULL CHECK(schema_version='m3m3-wallet-rpc-catchup/v4'),
    PRIMARY KEY(chain,commitment,signature)
);

CREATE TABLE IF NOT EXISTS wallet_rpc_generation_signature_v1 (
    generation_id TEXT NOT NULL REFERENCES wallet_rpc_generation_v1(generation_id),
    chain TEXT NOT NULL,
    commitment TEXT NOT NULL,
    signature TEXT NOT NULL,
    history_position INTEGER NOT NULL CHECK(history_position >= 0),
    PRIMARY KEY(generation_id,signature),
    UNIQUE(generation_id,history_position),
    UNIQUE(generation_id,chain,commitment,signature),
    FOREIGN KEY(chain,commitment,signature)
        REFERENCES wallet_rpc_signature_v1(chain,commitment,signature)
);

CREATE TABLE IF NOT EXISTS wallet_rpc_discovery_page_v1 (
    page_id TEXT PRIMARY KEY,
    generation_id TEXT NOT NULL
        REFERENCES wallet_rpc_generation_v1(generation_id),
    page_ordinal INTEGER NOT NULL CHECK(page_ordinal >= 0),
    requested_before_signature TEXT,
    outgoing_before_signature TEXT,
    response_signature_count INTEGER NOT NULL
        CHECK(response_signature_count >= 0),
    response_ordered_digest TEXT NOT NULL
        CHECK(length(response_ordered_digest)=64),
    queued_signature_count INTEGER NOT NULL
        CHECK(queued_signature_count >= 0),
    queued_ordered_digest TEXT NOT NULL
        CHECK(length(queued_ordered_digest)=64),
    boundary_proof_kind TEXT CHECK(boundary_proof_kind IS NULL OR
        boundary_proof_kind IN (
            'EXPLICIT_SIGNATURE_BOUNDARY','EXPLICIT_SLOT_BOUNDARY',
            'EXPLICIT_TIME_BOUNDARY','EMPTY_UNTIL_RESPONSE',
            'EMPTY_PROVIDER_EXHAUSTION',
            'FROM_NOW_ACTIVATION_FENCE_EXHAUSTION')),
    boundary_proof_confidence TEXT CHECK(
        boundary_proof_confidence IS NULL OR
        boundary_proof_confidence IN ('VERIFIED','PROVIDER_ASSUMED')),
    received_at_utc TEXT NOT NULL,
    schema_version TEXT NOT NULL
        CHECK(schema_version='m3m3-wallet-rpc-catchup/v4'),
    UNIQUE(generation_id,page_ordinal),
    CHECK(queued_signature_count <= response_signature_count),
    CHECK(
        (boundary_proof_kind IS NULL AND
         boundary_proof_confidence IS NULL) OR
        (boundary_proof_kind IS NOT NULL AND
         boundary_proof_confidence IS NOT NULL)
    ),
    CHECK(
        boundary_proof_kind IS NULL OR
        (boundary_proof_kind IN (
            'EMPTY_UNTIL_RESPONSE','EMPTY_PROVIDER_EXHAUSTION',
            'FROM_NOW_ACTIVATION_FENCE_EXHAUSTION') AND
         response_signature_count=0) OR
        (boundary_proof_kind IN (
            'EXPLICIT_SIGNATURE_BOUNDARY','EXPLICIT_SLOT_BOUNDARY',
            'EXPLICIT_TIME_BOUNDARY') AND
         response_signature_count>queued_signature_count)
    )
);

CREATE INDEX IF NOT EXISTS wrdp_generation_outgoing
    ON wallet_rpc_discovery_page_v1(
        generation_id,outgoing_before_signature,page_ordinal);

CREATE TABLE IF NOT EXISTS wallet_rpc_boundary_proof_promotion_v1 (
    promotion_id TEXT PRIMARY KEY,
    generation_id TEXT NOT NULL UNIQUE
        REFERENCES wallet_rpc_generation_v1(generation_id),
    prior_proof_kind TEXT NOT NULL CHECK(prior_proof_kind IN (
        'EMPTY_UNTIL_RESPONSE','EMPTY_PROVIDER_EXHAUSTION',
        'FROM_NOW_ACTIVATION_FENCE_EXHAUSTION')),
    prior_proof_confidence TEXT NOT NULL
        CHECK(prior_proof_confidence='PROVIDER_ASSUMED'),
    prior_proof_page_id TEXT NOT NULL
        REFERENCES wallet_rpc_discovery_page_v1(page_id),
    promoted_proof_kind TEXT NOT NULL CHECK(promoted_proof_kind IN (
        'EXPLICIT_SIGNATURE_BOUNDARY','EXPLICIT_SLOT_BOUNDARY',
        'EXPLICIT_TIME_BOUNDARY')),
    promoted_proof_confidence TEXT NOT NULL
        CHECK(promoted_proof_confidence='VERIFIED'),
    evidence_signature TEXT,
    evidence_slot INTEGER CHECK(evidence_slot IS NULL OR evidence_slot >= 0),
    evidence_time_utc TEXT,
    evidence_digest TEXT NOT NULL CHECK(length(evidence_digest)=64),
    promoted_at_utc TEXT NOT NULL,
    schema_version TEXT NOT NULL
        CHECK(schema_version='m3m3-wallet-rpc-catchup/v4'),
    CHECK(
        (promoted_proof_kind='EXPLICIT_SIGNATURE_BOUNDARY' AND
         evidence_signature IS NOT NULL AND evidence_slot IS NULL AND
         evidence_time_utc IS NULL) OR
        (promoted_proof_kind='EXPLICIT_SLOT_BOUNDARY' AND
         evidence_signature IS NULL AND evidence_slot IS NOT NULL AND
         evidence_time_utc IS NULL) OR
        (promoted_proof_kind='EXPLICIT_TIME_BOUNDARY' AND
         evidence_signature IS NULL AND evidence_slot IS NULL AND
         evidence_time_utc IS NOT NULL)
    )
);

CREATE TABLE IF NOT EXISTS wallet_rpc_completion_code_v1 (
    kind TEXT NOT NULL CHECK(kind IN ('ACTIVITY','SEED_TRADE','LINEAGE')),
    completion_code TEXT NOT NULL,
    semantic_class TEXT NOT NULL CHECK(semantic_class IN (
        'EFFECT_APPLIED','CLASSIFIED_NO_EFFECT',
        'FUNCTIONAL_PROCESSING_COMPLETE','SCOPE_NOOP')),
    requires_effects INTEGER NOT NULL CHECK(requires_effects IN (0,1)),
    schema_version TEXT NOT NULL
        CHECK(schema_version='m3m3-wallet-rpc-catchup/v4'),
    PRIMARY KEY(kind,completion_code)
);

INSERT INTO wallet_rpc_completion_code_v1(
    kind,completion_code,semantic_class,requires_effects,schema_version)
VALUES
    ('ACTIVITY','OBSERVED','EFFECT_APPLIED',1,'m3m3-wallet-rpc-catchup/v4'),
    ('SEED_TRADE','TRADE','EFFECT_APPLIED',1,'m3m3-wallet-rpc-catchup/v4'),
    ('SEED_TRADE','NO_CANDIDATE','CLASSIFIED_NO_EFFECT',0,'m3m3-wallet-rpc-catchup/v4'),
    ('SEED_TRADE','AMBIGUOUS','CLASSIFIED_NO_EFFECT',0,'m3m3-wallet-rpc-catchup/v4'),
    ('SEED_TRADE','CLASSIFIER_UNKNOWN','CLASSIFIED_NO_EFFECT',0,'m3m3-wallet-rpc-catchup/v4'),
    ('SEED_TRADE','FAILED_TRANSACTION','CLASSIFIED_NO_EFFECT',0,'m3m3-wallet-rpc-catchup/v4'),
    ('SEED_TRADE','WALLET_NOT_SIGNER','CLASSIFIED_NO_EFFECT',0,'m3m3-wallet-rpc-catchup/v4'),
    ('LINEAGE','PROCESSED','FUNCTIONAL_PROCESSING_COMPLETE',0,'m3m3-wallet-rpc-catchup/v4'),
    ('LINEAGE','LINEAGE_BLOCK_TIME_UNAVAILABLE','SCOPE_NOOP',0,'m3m3-wallet-rpc-catchup/v4'),
    ('LINEAGE','LINEAGE_BEFORE_WATCH_START_SLOT','SCOPE_NOOP',0,'m3m3-wallet-rpc-catchup/v4'),
    ('LINEAGE','LINEAGE_BEFORE_WATCH_START_TIME','SCOPE_NOOP',0,'m3m3-wallet-rpc-catchup/v4'),
    ('LINEAGE','LINEAGE_AFTER_EXPIRY','SCOPE_NOOP',0,'m3m3-wallet-rpc-catchup/v4'),
    ('LINEAGE','LINEAGE_EXPIRED_WITHOUT_DURABLE_ADMISSION','SCOPE_NOOP',0,'m3m3-wallet-rpc-catchup/v4'),
    ('LINEAGE','LINEAGE_FUNCTIONAL_SCOPE_CLOSED','SCOPE_NOOP',0,'m3m3-wallet-rpc-catchup/v4');

CREATE TABLE IF NOT EXISTS wallet_rpc_obligation_v1 (
    obligation_id TEXT PRIMARY KEY,
    generation_id TEXT NOT NULL,
    stream_id TEXT NOT NULL REFERENCES wallet_rpc_discovery_stream_v1(stream_id),
    chain TEXT NOT NULL,
    commitment TEXT NOT NULL,
    signature TEXT NOT NULL,
    wallet_address TEXT NOT NULL,
    kind TEXT NOT NULL CHECK(kind IN ('ACTIVITY','SEED_TRADE','LINEAGE')),
    scope_key TEXT NOT NULL,
    lane TEXT NOT NULL CHECK(lane IN ('LIVE','BACKLOG')),
    history_position INTEGER NOT NULL CHECK(history_position >= 0),
    state TEXT NOT NULL CHECK(state IN ('PENDING','RETRY_WAIT','DONE','BLOCKED')),
    attempt_count INTEGER NOT NULL DEFAULT 0 CHECK(attempt_count >= 0),
    next_attempt_at_utc TEXT,
    last_error_code TEXT,
    discovered_at_utc TEXT NOT NULL,
    completion_code TEXT,
    completed_at_utc TEXT,
    schema_version TEXT NOT NULL CHECK(schema_version='m3m3-wallet-rpc-catchup/v4'),
    UNIQUE(stream_id,signature,kind,scope_key),
    FOREIGN KEY(generation_id,chain,commitment,signature)
        REFERENCES wallet_rpc_generation_signature_v1(generation_id,chain,commitment,signature),
    FOREIGN KEY(kind,completion_code)
        REFERENCES wallet_rpc_completion_code_v1(kind,completion_code),
    CHECK((state='DONE') = (completed_at_utc IS NOT NULL)),
    CHECK((state='DONE') = (completion_code IS NOT NULL)),
    CHECK((state='RETRY_WAIT') = (next_attempt_at_utc IS NOT NULL)),
    CHECK(state<>'BLOCKED' OR last_error_code IS NOT NULL)
);

CREATE INDEX IF NOT EXISTS wro_schedule
    ON wallet_rpc_obligation_v1(state,lane,next_attempt_at_utc,wallet_address);
CREATE INDEX IF NOT EXISTS wro_generation_state
    ON wallet_rpc_obligation_v1(stream_id,generation_id,state);
CREATE INDEX IF NOT EXISTS wro_wallet_order
    ON wallet_rpc_obligation_v1(wallet_address,kind,state,history_position);
CREATE INDEX IF NOT EXISTS wro_signature_state
    ON wallet_rpc_obligation_v1(chain,commitment,signature,state);
CREATE UNIQUE INDEX IF NOT EXISTS wro_lineage_scope_signature_authority
    ON wallet_rpc_obligation_v1(
        chain,commitment,signature,wallet_address,scope_key)
    WHERE kind='LINEAGE';

CREATE TABLE IF NOT EXISTS wallet_rpc_obligation_required_receipt_v1 (
    obligation_id TEXT NOT NULL
        REFERENCES wallet_rpc_obligation_v1(obligation_id),
    functional_role TEXT NOT NULL CHECK(functional_role IN (
        'activity','trades','transfers','lineage','market_watch')),
    database_instance_id TEXT NOT NULL CHECK(length(database_instance_id)=32),
    receipt_sequence INTEGER NOT NULL CHECK(receipt_sequence>=1),
    receipt_hash TEXT NOT NULL CHECK(length(receipt_hash)=64),
    effect_kind TEXT NOT NULL,
    source_chain TEXT NOT NULL,
    source_signature TEXT NOT NULL,
    source_wallets_json TEXT NOT NULL
        CHECK(json_valid(source_wallets_json)
              AND json_type(source_wallets_json)='array'
              AND json_array_length(source_wallets_json)>=1),
    source_scope_key TEXT
        CHECK(source_scope_key IS NULL OR length(source_scope_key)>=1),
    schema_version TEXT NOT NULL
        CHECK(schema_version='m3m3-wallet-rpc-catchup/v4'),
    PRIMARY KEY(
        obligation_id,functional_role,database_instance_id,receipt_sequence),
    UNIQUE(obligation_id,functional_role,receipt_hash)
);

CREATE INDEX IF NOT EXISTS wror_functional_checkpoint
    ON wallet_rpc_obligation_required_receipt_v1(
        functional_role,database_instance_id,receipt_sequence);

CREATE TABLE IF NOT EXISTS wallet_rpc_scheduler_state_v1 (
    scheduler_key TEXT PRIMARY KEY,
    last_wallet_address TEXT,
    last_stream_id TEXT,
    live_deficit INTEGER NOT NULL DEFAULT 0 CHECK(live_deficit >= 0),
    backlog_deficit INTEGER NOT NULL DEFAULT 0 CHECK(backlog_deficit >= 0),
    scheduler_version TEXT NOT NULL,
    updated_at_utc TEXT NOT NULL,
    schema_version TEXT NOT NULL CHECK(schema_version='m3m3-wallet-rpc-catchup/v4')
);

CREATE TRIGGER IF NOT EXISTS wrg_insert_scanning_only
BEFORE INSERT ON wallet_rpc_generation_v1
WHEN NEW.state <> 'SCANNING'
BEGIN
    SELECT RAISE(ABORT,'new wallet RPC generation must start SCANNING');
END;

CREATE TRIGGER IF NOT EXISTS wrg_insert_contiguous_boundary
BEFORE INSERT ON wallet_rpc_generation_v1
WHEN NEW.generation_number <> (
        SELECT generation_number+1 FROM wallet_rpc_discovery_stream_v1
         WHERE stream_id=NEW.stream_id
    ) OR NEW.low_boundary_signature IS NOT (
        SELECT discovered_high_signature FROM wallet_rpc_discovery_stream_v1
         WHERE stream_id=NEW.stream_id
    )
BEGIN
    SELECT RAISE(ABORT,'wallet RPC generation must be contiguous from discovered watermark');
END;

CREATE TRIGGER IF NOT EXISTS wrg_valid_state_transition
BEFORE UPDATE OF state ON wallet_rpc_generation_v1
WHEN NOT (
    NEW.state = OLD.state OR
    (OLD.state='SCANNING' AND NEW.state IN ('SEALED','BLOCKED')) OR
    (OLD.state='SEALED' AND NEW.state IN ('DRAINING','COMMITTED','BLOCKED')) OR
    (OLD.state='DRAINING' AND NEW.state IN ('COMMITTED','BLOCKED'))
)
BEGIN
    SELECT RAISE(ABORT,'invalid wallet RPC generation state transition');
END;

CREATE TRIGGER IF NOT EXISTS wrg_seal_requires_complete_discovery
BEFORE UPDATE OF state ON wallet_rpc_generation_v1
WHEN NEW.state='SEALED' AND OLD.state='SCANNING' AND (
    NEW.sealed_at_utc IS NULL OR NEW.seal_reason IS NULL OR
    NEW.boundary_proof_kind IS NULL OR
    NEW.boundary_proof_confidence IS NULL OR
    NEW.boundary_proof_page_id IS NULL OR
    NOT EXISTS (
        SELECT 1 FROM wallet_rpc_discovery_page_v1 page
         WHERE page.page_id=NEW.boundary_proof_page_id
           AND page.generation_id=NEW.generation_id
           AND page.boundary_proof_kind=NEW.boundary_proof_kind
           AND page.boundary_proof_confidence=NEW.boundary_proof_confidence
    ) OR
    (NEW.seal_reason='LOW_BOUNDARY_REACHED' AND
        NEW.low_boundary_signature IS NULL) OR
    (NEW.seal_reason='PROVIDER_EXHAUSTED' AND
        NEW.low_boundary_signature IS NOT NULL) OR
    (NEW.seal_reason='SLOT_BOUNDARY_REACHED' AND NOT EXISTS (
        SELECT 1 FROM wallet_rpc_discovery_stream_v1 stream
         WHERE stream.stream_id=NEW.stream_id
           AND stream.boundary_slot IS NOT NULL
    )) OR
    (NEW.seal_reason='TIME_BOUNDARY_REACHED' AND NOT EXISTS (
        SELECT 1 FROM wallet_rpc_discovery_stream_v1 stream
         WHERE stream.stream_id=NEW.stream_id
           AND stream.boundary_time_utc IS NOT NULL
    )) OR
    (NEW.seal_reason='FROM_NOW_ACTIVATION_FENCE' AND (
        NEW.low_boundary_signature IS NOT NULL OR NOT EXISTS (
            SELECT 1 FROM wallet_rpc_discovery_stream_v1 stream
             WHERE stream.stream_id=NEW.stream_id
               AND stream.activation_proof_kind IN (
                   'FROM_NOW_PENDING_HEAD','FROM_NOW_EMPTY_HEAD')
        )
    )) OR
    NOT (
        (NEW.seal_reason='LOW_BOUNDARY_REACHED' AND (
            (NEW.boundary_proof_kind='EXPLICIT_SIGNATURE_BOUNDARY' AND
             NEW.boundary_proof_confidence='VERIFIED') OR
            (NEW.boundary_proof_kind='EMPTY_UNTIL_RESPONSE' AND
             NEW.boundary_proof_confidence='PROVIDER_ASSUMED')
        )) OR
        (NEW.seal_reason='PROVIDER_EXHAUSTED' AND
         NEW.boundary_proof_kind='EMPTY_PROVIDER_EXHAUSTION' AND
         NEW.boundary_proof_confidence='PROVIDER_ASSUMED') OR
        (NEW.seal_reason='SLOT_BOUNDARY_REACHED' AND
         NEW.boundary_proof_kind='EXPLICIT_SLOT_BOUNDARY' AND
         NEW.boundary_proof_confidence='VERIFIED') OR
        (NEW.seal_reason='TIME_BOUNDARY_REACHED' AND
         NEW.boundary_proof_kind='EXPLICIT_TIME_BOUNDARY' AND
         NEW.boundary_proof_confidence='VERIFIED') OR
        (NEW.seal_reason='FROM_NOW_ACTIVATION_FENCE' AND
         NEW.boundary_proof_kind='FROM_NOW_ACTIVATION_FENCE_EXHAUSTION' AND
         NEW.boundary_proof_confidence='PROVIDER_ASSUMED')
    ) OR
    NEW.discovered_count < 1 OR
    NEW.discovered_count <> (
        SELECT COUNT(*) FROM wallet_rpc_generation_signature_v1
         WHERE generation_id=NEW.generation_id
    ) OR
    EXISTS (
        SELECT 1 FROM wallet_rpc_generation_signature_v1 relation
         WHERE relation.generation_id=NEW.generation_id
           AND NOT EXISTS (
               SELECT 1 FROM wallet_rpc_obligation_v1 obligation
                WHERE obligation.generation_id=relation.generation_id
                  AND obligation.chain=relation.chain
                  AND obligation.commitment=relation.commitment
                  AND obligation.signature=relation.signature
           )
    ) OR
    NEW.high_signature IS NOT (
        SELECT signature FROM wallet_rpc_generation_signature_v1
         WHERE generation_id=NEW.generation_id ORDER BY history_position LIMIT 1
    ) OR
    NEW.high_slot IS NOT (
        SELECT signature.slot
          FROM wallet_rpc_generation_signature_v1 relation
          JOIN wallet_rpc_signature_v1 signature
            ON signature.chain=relation.chain
           AND signature.commitment=relation.commitment
           AND signature.signature=relation.signature
         WHERE relation.generation_id=NEW.generation_id
         ORDER BY relation.history_position LIMIT 1
    )
)
BEGIN
    SELECT RAISE(ABORT,'wallet RPC generation cannot seal without complete discovery');
END;

CREATE TRIGGER IF NOT EXISTS wrg_commit_requires_complete_obligations
BEFORE UPDATE OF state ON wallet_rpc_generation_v1
WHEN NEW.state='COMMITTED' AND OLD.state<>'COMMITTED' AND (
    NEW.boundary_proof_confidence<>'VERIFIED' OR
    EXISTS (
        SELECT 1 FROM wallet_rpc_obligation_v1
         WHERE generation_id=NEW.generation_id AND state<>'DONE'
    ) OR
    EXISTS (
        SELECT 1 FROM wallet_rpc_generation_v1 prior
         WHERE prior.stream_id=NEW.stream_id
           AND prior.generation_number<NEW.generation_number
           AND prior.state<>'COMMITTED'
    )
)
BEGIN
    SELECT RAISE(ABORT,'wallet RPC generation has pending or prior work or lacks verified authority');
END;

CREATE TRIGGER IF NOT EXISTS wrg_identity_immutable
BEFORE UPDATE OF stream_id,generation_number,low_boundary_signature
ON wallet_rpc_generation_v1
WHEN NEW.stream_id IS NOT OLD.stream_id OR
     NEW.generation_number IS NOT OLD.generation_number OR
     NEW.low_boundary_signature IS NOT OLD.low_boundary_signature
BEGIN
    SELECT RAISE(ABORT,'wallet RPC generation identity is immutable');
END;

CREATE TRIGGER IF NOT EXISTS wrg_sealed_boundary_immutable
BEFORE UPDATE OF high_signature,high_slot,seal_reason,sealed_at_utc,
                 boundary_proof_kind,boundary_proof_confidence,
                 boundary_proof_page_id
ON wallet_rpc_generation_v1
WHEN OLD.state<>'SCANNING' AND (
    NEW.high_signature IS NOT OLD.high_signature OR
    NEW.high_slot IS NOT OLD.high_slot OR
    NEW.seal_reason IS NOT OLD.seal_reason OR
    NEW.sealed_at_utc IS NOT OLD.sealed_at_utc OR
    NEW.boundary_proof_kind IS NOT OLD.boundary_proof_kind OR
    NEW.boundary_proof_confidence IS NOT OLD.boundary_proof_confidence OR
    NEW.boundary_proof_page_id IS NOT OLD.boundary_proof_page_id
)
AND NOT (
    NEW.high_signature IS OLD.high_signature AND
    NEW.high_slot IS OLD.high_slot AND
    NEW.seal_reason IS OLD.seal_reason AND
    NEW.sealed_at_utc IS OLD.sealed_at_utc AND
    NEW.boundary_proof_page_id IS OLD.boundary_proof_page_id AND
    OLD.boundary_proof_confidence='PROVIDER_ASSUMED' AND
    NEW.boundary_proof_confidence='VERIFIED' AND
    EXISTS (
        SELECT 1 FROM wallet_rpc_boundary_proof_promotion_v1 promotion
         WHERE promotion.generation_id=OLD.generation_id
           AND promotion.prior_proof_kind=OLD.boundary_proof_kind
           AND promotion.prior_proof_confidence=OLD.boundary_proof_confidence
           AND promotion.prior_proof_page_id=OLD.boundary_proof_page_id
           AND promotion.promoted_proof_kind=NEW.boundary_proof_kind
           AND promotion.promoted_proof_confidence=NEW.boundary_proof_confidence
    )
)
BEGIN
    SELECT RAISE(ABORT,'sealed wallet RPC generation boundary is immutable');
END;

CREATE TRIGGER IF NOT EXISTS wrbp_valid_insert
BEFORE INSERT ON wallet_rpc_boundary_proof_promotion_v1
WHEN NOT EXISTS (
    SELECT 1
      FROM wallet_rpc_generation_v1 generation
      JOIN wallet_rpc_discovery_stream_v1 stream
        ON stream.stream_id=generation.stream_id
     WHERE generation.generation_id=NEW.generation_id
       AND generation.state IN ('SEALED','DRAINING')
       AND generation.boundary_proof_kind=NEW.prior_proof_kind
       AND generation.boundary_proof_confidence=NEW.prior_proof_confidence
       AND generation.boundary_proof_page_id=NEW.prior_proof_page_id
       AND NEW.evidence_digest<>(
           SELECT response_ordered_digest
             FROM wallet_rpc_discovery_page_v1
            WHERE page_id=NEW.prior_proof_page_id)
       AND (
           (NEW.promoted_proof_kind='EXPLICIT_SIGNATURE_BOUNDARY' AND
            NEW.evidence_signature=generation.low_boundary_signature) OR
           (NEW.promoted_proof_kind='EXPLICIT_SLOT_BOUNDARY' AND
            NEW.evidence_slot=stream.boundary_slot) OR
           (NEW.promoted_proof_kind='EXPLICIT_TIME_BOUNDARY' AND
            NEW.evidence_time_utc=stream.boundary_time_utc)
       )
)
BEGIN
    SELECT RAISE(ABORT,'wallet RPC boundary promotion contradicts durable boundary');
END;

CREATE TRIGGER IF NOT EXISTS wrbp_immutable
BEFORE UPDATE ON wallet_rpc_boundary_proof_promotion_v1
BEGIN
    SELECT RAISE(ABORT,'wallet RPC boundary promotion is immutable');
END;

CREATE TRIGGER IF NOT EXISTS wrbp_no_delete
BEFORE DELETE ON wallet_rpc_boundary_proof_promotion_v1
BEGIN
    SELECT RAISE(ABORT,'wallet RPC boundary promotion is append-only');
END;

CREATE TRIGGER IF NOT EXISTS wrg_count_immutable_after_seal
BEFORE UPDATE OF discovered_count ON wallet_rpc_generation_v1
WHEN OLD.state<>'SCANNING' AND NEW.discovered_count<>OLD.discovered_count
BEGIN
    SELECT RAISE(ABORT,'sealed wallet RPC generation count is immutable');
END;

CREATE TRIGGER IF NOT EXISTS wrgs_increment_discovered_count
AFTER INSERT ON wallet_rpc_generation_signature_v1
BEGIN
    UPDATE wallet_rpc_generation_v1
       SET discovered_count=discovered_count+1
     WHERE generation_id=NEW.generation_id;
END;

CREATE TRIGGER IF NOT EXISTS wrgs_immutable
BEFORE UPDATE ON wallet_rpc_generation_signature_v1
BEGIN
    SELECT RAISE(ABORT,'wallet RPC generation signature is immutable');
END;

CREATE TRIGGER IF NOT EXISTS wrgs_no_delete
BEFORE DELETE ON wallet_rpc_generation_signature_v1
BEGIN
    SELECT RAISE(ABORT,'wallet RPC generation signature is append-only');
END;

CREATE TRIGGER IF NOT EXISTS wrdp_no_insert_after_seal
BEFORE INSERT ON wallet_rpc_discovery_page_v1
WHEN (SELECT state FROM wallet_rpc_generation_v1
       WHERE generation_id=NEW.generation_id) <> 'SCANNING'
BEGIN
    SELECT RAISE(ABORT,'cannot add page receipts to a sealed generation');
END;

CREATE TRIGGER IF NOT EXISTS wrdp_immutable
BEFORE UPDATE ON wallet_rpc_discovery_page_v1
BEGIN
    SELECT RAISE(ABORT,'wallet RPC discovery page receipt is immutable');
END;

CREATE TRIGGER IF NOT EXISTS wrdp_no_delete
BEFORE DELETE ON wallet_rpc_discovery_page_v1
BEGIN
    SELECT RAISE(ABORT,'wallet RPC discovery page receipt is append-only');
END;

CREATE TRIGGER IF NOT EXISTS wrsig_discovery_identity_immutable
BEFORE UPDATE OF chain,commitment,signature,slot,discovered_at_utc
ON wallet_rpc_signature_v1
WHEN NEW.chain IS NOT OLD.chain OR
     NEW.commitment IS NOT OLD.commitment OR
     NEW.signature IS NOT OLD.signature OR
     NEW.slot IS NOT OLD.slot OR
     NEW.discovered_at_utc IS NOT OLD.discovered_at_utc
BEGIN
    SELECT RAISE(ABORT,'wallet RPC signature discovery identity is immutable');
END;

CREATE TRIGGER IF NOT EXISTS wrsig_no_delete
BEFORE DELETE ON wallet_rpc_signature_v1
BEGIN
    SELECT RAISE(ABORT,'wallet RPC signature is append-only');
END;

CREATE TRIGGER IF NOT EXISTS wrgs_no_insert_after_seal
BEFORE INSERT ON wallet_rpc_generation_signature_v1
WHEN (SELECT state FROM wallet_rpc_generation_v1
       WHERE generation_id=NEW.generation_id) <> 'SCANNING'
BEGIN
    SELECT RAISE(ABORT,'cannot add signatures to a sealed generation');
END;

CREATE TRIGGER IF NOT EXISTS wrgs_matches_generation_stream
BEFORE INSERT ON wallet_rpc_generation_signature_v1
WHEN NOT EXISTS (
    SELECT 1
      FROM wallet_rpc_generation_v1 generation
      JOIN wallet_rpc_discovery_stream_v1 stream
        ON stream.stream_id=generation.stream_id
     WHERE generation.generation_id=NEW.generation_id
       AND stream.chain=NEW.chain
       AND stream.commitment=NEW.commitment
)
BEGIN
    SELECT RAISE(ABORT,'generation signature contradicts its discovery stream');
END;

CREATE TRIGGER IF NOT EXISTS wro_identity_immutable
BEFORE UPDATE OF obligation_id,generation_id,stream_id,chain,commitment,signature,
                 wallet_address,kind,scope_key,lane,history_position,discovered_at_utc
ON wallet_rpc_obligation_v1
WHEN NEW.obligation_id IS NOT OLD.obligation_id OR
     NEW.generation_id IS NOT OLD.generation_id OR
     NEW.stream_id IS NOT OLD.stream_id OR
     NEW.chain IS NOT OLD.chain OR
     NEW.commitment IS NOT OLD.commitment OR
     NEW.signature IS NOT OLD.signature OR
     NEW.wallet_address IS NOT OLD.wallet_address OR
     NEW.kind IS NOT OLD.kind OR
     NEW.scope_key IS NOT OLD.scope_key OR
     NEW.lane IS NOT OLD.lane OR
     NEW.history_position IS NOT OLD.history_position OR
     NEW.discovered_at_utc IS NOT OLD.discovered_at_utc
BEGIN
    SELECT RAISE(ABORT,'wallet RPC obligation identity is immutable');
END;

CREATE TRIGGER IF NOT EXISTS wro_no_delete
BEFORE DELETE ON wallet_rpc_obligation_v1
BEGIN
    SELECT RAISE(ABORT,'wallet RPC obligation is append-only');
END;

CREATE TRIGGER IF NOT EXISTS wrcc_no_insert
BEFORE INSERT ON wallet_rpc_completion_code_v1
BEGIN
    SELECT RAISE(ABORT,'wallet RPC completion catalog is immutable');
END;

CREATE TRIGGER IF NOT EXISTS wrcc_no_update
BEFORE UPDATE ON wallet_rpc_completion_code_v1
BEGIN
    SELECT RAISE(ABORT,'wallet RPC completion catalog is immutable');
END;

CREATE TRIGGER IF NOT EXISTS wrcc_no_delete
BEFORE DELETE ON wallet_rpc_completion_code_v1
BEGIN
    SELECT RAISE(ABORT,'wallet RPC completion catalog is immutable');
END;

CREATE TRIGGER IF NOT EXISTS wrs_scan_checkpoint_is_queued
BEFORE UPDATE OF scan_before_signature ON wallet_rpc_discovery_stream_v1
WHEN NEW.scan_before_signature IS NOT OLD.scan_before_signature AND
     NEW.scan_before_signature IS NOT NULL AND (
         NEW.state<>'SCANNING' OR NOT EXISTS (
             SELECT 1
               FROM wallet_rpc_generation_v1 generation
               JOIN wallet_rpc_generation_signature_v1 relation
                 ON relation.generation_id=generation.generation_id
              WHERE generation.stream_id=NEW.stream_id
                AND generation.state='SCANNING'
                AND relation.signature=NEW.scan_before_signature
         )
     )
BEGIN
    SELECT RAISE(ABORT,'pagination checkpoint must reference a queued signature');
END;

CREATE TRIGGER IF NOT EXISTS wrs_identity_immutable
BEFORE UPDATE OF stream_id,chain,wallet_address,commitment,purpose,scope_key
ON wallet_rpc_discovery_stream_v1
WHEN NEW.stream_id IS NOT OLD.stream_id OR
     NEW.chain IS NOT OLD.chain OR
     NEW.wallet_address IS NOT OLD.wallet_address OR
     NEW.commitment IS NOT OLD.commitment OR
     NEW.purpose IS NOT OLD.purpose OR
     NEW.scope_key IS NOT OLD.scope_key
BEGIN
    SELECT RAISE(ABORT,'wallet RPC discovery stream identity is immutable');
END;

CREATE TRIGGER IF NOT EXISTS wrs_activation_proof_immutable
BEFORE UPDATE OF activation_proof_kind,activation_proof_confidence,
                 activation_fence_at_utc,activation_observed_at_utc
ON wallet_rpc_discovery_stream_v1
WHEN NOT (
    (NEW.activation_proof_kind IS OLD.activation_proof_kind AND
     NEW.activation_proof_confidence IS OLD.activation_proof_confidence AND
     NEW.activation_fence_at_utc IS OLD.activation_fence_at_utc AND
     NEW.activation_observed_at_utc IS OLD.activation_observed_at_utc) OR
    (OLD.activation_proof_kind='FROM_NOW_PENDING_HEAD' AND
     OLD.activation_proof_confidence='LOCAL_DURABLE_FENCE' AND
     NEW.activation_proof_kind IN (
         'FROM_NOW_EMPTY_HEAD','FROM_NOW_NONEMPTY_HEAD',
         'FROM_NOW_RECOVERED_FENCE') AND
     NEW.activation_proof_confidence='PROVIDER_ASSUMED' AND
     NEW.activation_fence_at_utc IS OLD.activation_fence_at_utc AND
     NEW.activation_observed_at_utc IS NOT NULL)
)
BEGIN
    SELECT RAISE(ABORT,'wallet RPC activation proof is immutable');
END;

CREATE TRIGGER IF NOT EXISTS wrs_empty_observation_count_monotonic
BEFORE UPDATE OF empty_head_observation_count
ON wallet_rpc_discovery_stream_v1
WHEN NEW.empty_head_observation_count < OLD.empty_head_observation_count
BEGIN
    SELECT RAISE(ABORT,'empty-head observation count cannot decrease');
END;

CREATE TRIGGER IF NOT EXISTS wrs_discovered_watermark_requires_seal
BEFORE UPDATE OF discovered_high_signature,discovered_high_slot
ON wallet_rpc_discovery_stream_v1
WHEN NOT (
    NEW.discovered_high_signature IS OLD.discovered_high_signature AND
    NEW.discovered_high_slot IS OLD.discovered_high_slot
) AND NOT (
    OLD.activation_proof_kind IS 'FROM_NOW_PENDING_HEAD' AND
    NEW.activation_proof_kind IS 'FROM_NOW_NONEMPTY_HEAD' AND
    NEW.discovered_high_signature=NEW.processed_high_signature AND
    NEW.discovered_high_slot=NEW.processed_high_slot
) AND NOT EXISTS (
    SELECT 1 FROM wallet_rpc_generation_v1 generation
     WHERE generation.stream_id=NEW.stream_id
       AND generation.state IN ('SEALED','DRAINING','COMMITTED')
       AND generation.high_signature=NEW.discovered_high_signature
       AND generation.high_slot=NEW.discovered_high_slot
)
BEGIN
    SELECT RAISE(ABORT,'discovered watermark requires a sealed generation');
END;

CREATE TRIGGER IF NOT EXISTS wro_no_insert_after_seal
BEFORE INSERT ON wallet_rpc_obligation_v1
WHEN (SELECT state FROM wallet_rpc_generation_v1
       WHERE generation_id=NEW.generation_id) <> 'SCANNING'
BEGIN
    SELECT RAISE(ABORT,'cannot add obligations to a sealed generation');
END;

CREATE TRIGGER IF NOT EXISTS wro_matches_generation_stream
BEFORE INSERT ON wallet_rpc_obligation_v1
WHEN NOT EXISTS (
    SELECT 1
      FROM wallet_rpc_generation_v1 generation
      JOIN wallet_rpc_discovery_stream_v1 stream
        ON stream.stream_id=generation.stream_id
      JOIN wallet_rpc_generation_signature_v1 relation
        ON relation.generation_id=generation.generation_id
       AND relation.chain=NEW.chain
       AND relation.commitment=NEW.commitment
       AND relation.signature=NEW.signature
     WHERE generation.generation_id=NEW.generation_id
       AND stream.stream_id=NEW.stream_id
       AND stream.chain=NEW.chain
       AND stream.commitment=NEW.commitment
       AND stream.wallet_address=NEW.wallet_address
       AND relation.history_position=NEW.history_position
)
BEGIN
    SELECT RAISE(ABORT,'obligation contradicts its generation or discovery stream');
END;

CREATE TRIGGER IF NOT EXISTS wro_valid_state_transition
BEFORE UPDATE OF state ON wallet_rpc_obligation_v1
WHEN NOT (
    NEW.state=OLD.state OR
    (OLD.state='PENDING' AND NEW.state IN ('RETRY_WAIT','DONE','BLOCKED')) OR
    (OLD.state='RETRY_WAIT' AND NEW.state IN ('PENDING','DONE','BLOCKED'))
)
BEGIN
    SELECT RAISE(ABORT,'invalid wallet RPC obligation state transition');
END;

CREATE TRIGGER IF NOT EXISTS wro_completion_code_immutable
BEFORE UPDATE OF completion_code ON wallet_rpc_obligation_v1
WHEN NOT (
    NEW.completion_code IS OLD.completion_code OR
    (OLD.completion_code IS NULL AND NEW.completion_code IS NOT NULL AND
     NEW.state='DONE')
)
BEGIN
    SELECT RAISE(ABORT,'wallet RPC obligation completion code is immutable');
END;

CREATE TRIGGER IF NOT EXISTS wro_completion_code_semantic_insert
BEFORE INSERT ON wallet_rpc_obligation_v1
WHEN NEW.completion_code IS NOT NULL AND NOT EXISTS (
    SELECT 1 FROM wallet_rpc_completion_code_v1 catalog
     WHERE catalog.kind=NEW.kind
       AND catalog.completion_code=NEW.completion_code
)
BEGIN
    SELECT RAISE(ABORT,'completion code is invalid for obligation kind');
END;

CREATE TRIGGER IF NOT EXISTS wro_completion_code_semantic_update
BEFORE UPDATE OF state,completion_code ON wallet_rpc_obligation_v1
WHEN NEW.completion_code IS NOT NULL AND NOT EXISTS (
    SELECT 1 FROM wallet_rpc_completion_code_v1 catalog
     WHERE catalog.kind=NEW.kind
       AND catalog.completion_code=NEW.completion_code
)
BEGIN
    SELECT RAISE(ABORT,'completion code is invalid for obligation kind');
END;

CREATE TRIGGER IF NOT EXISTS wror_immutable
BEFORE UPDATE ON wallet_rpc_obligation_required_receipt_v1
BEGIN
    SELECT RAISE(ABORT,'wallet RPC required functional receipts are immutable');
END;

CREATE TRIGGER IF NOT EXISTS wror_no_delete
BEFORE DELETE ON wallet_rpc_obligation_required_receipt_v1
BEGIN
    SELECT RAISE(ABORT,'wallet RPC required functional receipts are immutable');
END;

CREATE TRIGGER IF NOT EXISTS wror_no_insert_after_done
BEFORE INSERT ON wallet_rpc_obligation_required_receipt_v1
WHEN EXISTS (
    SELECT 1 FROM wallet_rpc_obligation_v1 obligation
     WHERE obligation.obligation_id=NEW.obligation_id
       AND obligation.state='DONE'
)
BEGIN
    SELECT RAISE(ABORT,'completed obligation receipt set is immutable');
END;

CREATE TRIGGER IF NOT EXISTS wror_matches_obligation_provenance
BEFORE INSERT ON wallet_rpc_obligation_required_receipt_v1
WHEN NOT EXISTS (
    SELECT 1 FROM wallet_rpc_obligation_v1 obligation
     WHERE obligation.obligation_id=NEW.obligation_id
       AND obligation.chain=NEW.source_chain
       AND obligation.signature=NEW.source_signature
       AND EXISTS (
           SELECT 1 FROM json_each(NEW.source_wallets_json)
            WHERE value=obligation.wallet_address
       )
       AND NOT EXISTS (
           SELECT 1 FROM json_each(NEW.source_wallets_json)
            WHERE type<>'text' OR length(value)<1
       )
       AND json_array_length(NEW.source_wallets_json)=(
           SELECT COUNT(DISTINCT value)
             FROM json_each(NEW.source_wallets_json)
       )
       AND NEW.source_wallets_json=(
           SELECT json_group_array(value) FROM (
               SELECT value FROM json_each(NEW.source_wallets_json)
                ORDER BY value
           )
       )
       AND (
           (NEW.functional_role='activity'
            AND NEW.effect_kind='ACTIVITY_OBSERVATION'
            AND NEW.source_scope_key IS NULL)
           OR (NEW.functional_role='trades'
               AND NEW.effect_kind='CANONICAL_TRADE'
               AND NEW.source_scope_key IS NULL)
           OR (NEW.functional_role='transfers'
               AND NEW.effect_kind='CANONICAL_TRANSFER'
               AND NEW.source_scope_key IS NULL)
           OR (NEW.functional_role='market_watch'
               AND NEW.effect_kind='MARKET_WATCH_TRIGGER'
               AND NEW.source_scope_key IS NULL)
           OR (NEW.functional_role='lineage'
               AND NEW.effect_kind IN (
                   'LINEAGE_ROOT','LINEAGE_MEMBER','LINEAGE_BALANCE',
                   'LINEAGE_STATE_TRANSITION')
               AND NEW.source_scope_key IS NOT NULL)
       )
       AND (
           (obligation.kind='ACTIVITY'
            AND NEW.effect_kind='ACTIVITY_OBSERVATION')
           OR (obligation.kind='SEED_TRADE'
               AND NEW.effect_kind IN (
                   'CANONICAL_TRADE','MARKET_WATCH_TRIGGER',
                   'LINEAGE_ROOT','LINEAGE_BALANCE'))
           OR (obligation.kind='LINEAGE'
               AND NEW.effect_kind IN (
                   'CANONICAL_TRADE','CANONICAL_TRANSFER',
                   'MARKET_WATCH_TRIGGER','LINEAGE_MEMBER',
                   'LINEAGE_BALANCE','LINEAGE_STATE_TRANSITION')
               AND (NEW.source_scope_key IS NULL
                    OR NEW.source_scope_key=obligation.scope_key))
       )
)
BEGIN
    SELECT RAISE(ABORT,
        'functional receipt provenance contradicts wallet RPC obligation');
END;

CREATE TRIGGER IF NOT EXISTS wro_done_requires_receipt_insert
BEFORE INSERT ON wallet_rpc_obligation_v1
WHEN NEW.state='DONE' AND EXISTS (
    SELECT 1 FROM wallet_rpc_completion_code_v1 catalog
     WHERE catalog.kind=NEW.kind
       AND catalog.completion_code=NEW.completion_code
       AND catalog.requires_effects=1
) AND NOT EXISTS (
    SELECT 1 FROM wallet_rpc_obligation_required_receipt_v1 receipt
     WHERE receipt.obligation_id=NEW.obligation_id
       AND ((NEW.kind='ACTIVITY' AND receipt.functional_role='activity') OR
            (NEW.kind='SEED_TRADE' AND receipt.functional_role='trades'))
)
BEGIN
    SELECT RAISE(ABORT,'effect completion requires a functional receipt');
END;

CREATE TRIGGER IF NOT EXISTS wro_done_requires_receipt_update
BEFORE UPDATE OF state,completion_code ON wallet_rpc_obligation_v1
WHEN NEW.state='DONE' AND EXISTS (
    SELECT 1 FROM wallet_rpc_completion_code_v1 catalog
     WHERE catalog.kind=NEW.kind
       AND catalog.completion_code=NEW.completion_code
       AND catalog.requires_effects=1
) AND NOT EXISTS (
    SELECT 1 FROM wallet_rpc_obligation_required_receipt_v1 receipt
     WHERE receipt.obligation_id=NEW.obligation_id
       AND ((NEW.kind='ACTIVITY' AND receipt.functional_role='activity') OR
            (NEW.kind='SEED_TRADE' AND receipt.functional_role='trades'))
)
BEGIN
    SELECT RAISE(ABORT,'effect completion requires a functional receipt');
END;

CREATE TRIGGER IF NOT EXISTS wrs_processed_watermark_requires_commit
BEFORE UPDATE OF processed_high_signature,processed_high_slot
ON wallet_rpc_discovery_stream_v1
WHEN NOT (
    NEW.processed_high_signature IS OLD.processed_high_signature AND
    NEW.processed_high_slot IS OLD.processed_high_slot
) AND NOT (
    OLD.activation_proof_kind IS 'FROM_NOW_PENDING_HEAD' AND
    NEW.activation_proof_kind IS 'FROM_NOW_NONEMPTY_HEAD' AND
    NEW.processed_high_signature=NEW.discovered_high_signature AND
    NEW.processed_high_slot=NEW.discovered_high_slot
) AND NOT EXISTS (
    SELECT 1 FROM wallet_rpc_generation_v1 generation
     WHERE generation.stream_id=NEW.stream_id
       AND generation.state='COMMITTED'
       AND generation.boundary_proof_confidence='VERIFIED'
       AND generation.high_signature=NEW.processed_high_signature
       AND generation.high_slot=NEW.processed_high_slot
)
BEGIN
    SELECT RAISE(ABORT,'processed watermark requires a committed generation');
END;
"""


class WalletRpcCatchupStateError(ValueError):
    """A requested V6.1 transition would violate durable queue safety."""


def _required_text(value, name):
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} required")
    return value


def _choice(value, values, name):
    if value not in values:
        raise ValueError(f"unsupported {name}")
    return value


def _utc(value):
    return utc_timestamp(value)


def _identity(*parts):
    payload = json.dumps(parts, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(payload.encode()).hexdigest()


def _ordered_digest(payload):
    encoded = json.dumps(
        payload, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
    return hashlib.sha256(encoded.encode()).hexdigest()


@dataclass(frozen=True)
class WalletRpcBoundaryProofV1:
    kind: str
    confidence: str

    def __post_init__(self):
        _choice(
            self.kind, BOUNDARY_PROOF_KINDS | ACTIVATION_PROOF_KINDS,
            "boundary proof kind")
        _choice(
            self.confidence, BOUNDARY_PROOF_CONFIDENCES,
            "boundary proof confidence")
        if (self.kind in VERIFIED_BOUNDARY_PROOF_KINDS and
                self.confidence != "VERIFIED"):
            raise ValueError("explicit boundary proof must be verified")
        if (self.kind in PROVIDER_ASSUMED_BOUNDARY_PROOF_KINDS and
                self.confidence != "PROVIDER_ASSUMED"):
            raise ValueError("provider-exhaustion proof must remain assumed")


@dataclass(frozen=True)
class WalletRpcBoundaryPromotionEvidenceV1:
    """New corroborating evidence that can promote one sealed boundary."""

    proof: WalletRpcBoundaryProofV1
    evidence_digest: str
    signature: str | None = None
    slot: int | None = None
    time_utc: str | None = None

    def __post_init__(self):
        if (not isinstance(self.proof, WalletRpcBoundaryProofV1) or
                self.proof.kind not in VERIFIED_BOUNDARY_PROOF_KINDS or
                self.proof.confidence != "VERIFIED"):
            raise ValueError("verified explicit boundary proof required")
        if (not isinstance(self.evidence_digest, str) or
                len(self.evidence_digest) != 64 or
                any(char not in "0123456789abcdef"
                    for char in self.evidence_digest)):
            raise ValueError("boundary evidence digest must be lowercase SHA-256")
        supplied = sum(value is not None for value in (
            self.signature, self.slot, self.time_utc))
        if supplied != 1:
            raise ValueError("exactly one boundary evidence value required")
        if self.proof.kind == "EXPLICIT_SIGNATURE_BOUNDARY":
            if self.signature is None:
                raise ValueError("signature boundary evidence required")
            solana_signature(self.signature)
        elif self.proof.kind == "EXPLICIT_SLOT_BOUNDARY":
            if type(self.slot) is not int or self.slot < 0:
                raise ValueError("slot boundary evidence required")
        elif self.proof.kind == "EXPLICIT_TIME_BOUNDARY":
            if self.time_utc is None:
                raise ValueError("time boundary evidence required")
            object.__setattr__(self, "time_utc", _utc(self.time_utc))


@dataclass(frozen=True)
class WalletRpcGenerationReadinessV1:
    generation_id: str
    authority_policy: str
    functional_complete: bool
    predecessors_committed: bool
    boundary_verified: bool
    policy_complete: bool
    authority_eligible: bool
    committable: bool


@dataclass(frozen=True)
class WalletRpcBoundaryProofPromotionV1:
    promotion_id: str
    generation_id: str
    prior_proof_kind: str
    prior_proof_confidence: str
    prior_proof_page_id: str
    promoted_proof_kind: str
    promoted_proof_confidence: str
    evidence_signature: str | None
    evidence_slot: int | None
    evidence_time_utc: str | None
    evidence_digest: str
    promoted_at_utc: str


@dataclass(frozen=True)
class WalletRpcDiscoveryPageItemV1:
    """Immutable provider evidence used to fingerprint an ordered page."""

    signature: str
    slot: int
    block_time: int | None = None
    transaction_index: int | None = None
    error: object | None = None
    memo: str | None = None
    confirmation_status: str | None = None

    def __post_init__(self):
        solana_signature(self.signature)
        if type(self.slot) is not int or self.slot < 0:
            raise ValueError("slot must be a nonnegative integer")
        for value, name in ((self.block_time, "block time"),
                            (self.transaction_index, "transaction index")):
            if value is not None and (type(value) is not int or value < 0):
                raise ValueError(f"{name} must be a nonnegative integer or None")
        if self.memo is not None and not isinstance(self.memo, str):
            raise ValueError("memo must be a string or None")
        if self.confirmation_status not in {None, "confirmed", "finalized"}:
            raise ValueError("unsupported confirmation status")

    def storage_payload(self):
        return (
            self.signature, self.slot, self.block_time,
            self.transaction_index,
        )

    def digest_payload(self):
        return (
            self.signature, self.slot, self.block_time,
            self.transaction_index, self.error, self.memo,
            self.confirmation_status,
        )


@dataclass(frozen=True)
class WalletRpcObligationSpecV1:
    kind: str
    scope_key: str
    lane: str = "BACKLOG"

    def __post_init__(self):
        _choice(self.kind, OBLIGATION_KINDS, "obligation kind")
        _required_text(self.scope_key, "scope key")
        _choice(self.lane, OBLIGATION_LANES, "obligation lane")


@dataclass(frozen=True)
class WalletRpcDiscoveredSignatureV1:
    signature: str
    slot: int
    block_time: int | None = None
    transaction_index: int | None = None
    obligations: tuple[WalletRpcObligationSpecV1, ...] = ()

    def __post_init__(self):
        solana_signature(self.signature)
        if type(self.slot) is not int or self.slot < 0:
            raise ValueError("slot must be a nonnegative integer")
        for value, name in ((self.block_time, "block time"),
                            (self.transaction_index, "transaction index")):
            if value is not None and (type(value) is not int or value < 0):
                raise ValueError(f"{name} must be a nonnegative integer or None")
        if type(self.obligations) is not tuple or not self.obligations:
            raise ValueError("at least one immutable obligation required")
        if any(not isinstance(item, WalletRpcObligationSpecV1)
               for item in self.obligations):
            raise ValueError("validated obligation specs required")
        identities = [(item.kind, item.scope_key) for item in self.obligations]
        if len(identities) != len(set(identities)):
            raise ValueError("duplicate obligation in discovered signature")


@dataclass(frozen=True)
class WalletRpcDiscoveryStreamV1:
    stream_id: str
    chain: str
    wallet_address: str
    commitment: str
    purpose: str
    scope_key: str
    state: str
    processed_high_signature: str | None
    processed_high_slot: int | None
    discovered_high_signature: str | None
    discovered_high_slot: int | None
    scan_before_signature: str | None
    scan_high_signature: str | None
    scan_high_slot: int | None
    boundary_signature: str | None
    boundary_slot: int | None
    boundary_time_utc: str | None
    activation_proof_kind: str | None
    activation_proof_confidence: str | None
    activation_fence_at_utc: str | None
    activation_observed_at_utc: str | None
    empty_head_observation_count: int
    generation_number: int
    updated_at_utc: str


@dataclass(frozen=True)
class WalletRpcGenerationV1:
    generation_id: str
    stream_id: str
    generation_number: int
    low_boundary_signature: str | None
    high_signature: str | None
    high_slot: int | None
    state: str
    discovered_count: int
    created_at_utc: str
    sealed_at_utc: str | None
    seal_reason: str | None
    boundary_proof_kind: str | None
    boundary_proof_confidence: str | None
    boundary_proof_page_id: str | None
    committed_at_utc: str | None


@dataclass(frozen=True)
class WalletRpcDiscoveryPageV1:
    page_id: str
    generation_id: str
    page_ordinal: int
    requested_before_signature: str | None
    outgoing_before_signature: str | None
    response_signature_count: int
    response_ordered_digest: str
    queued_signature_count: int
    queued_ordered_digest: str
    boundary_proof_kind: str | None
    boundary_proof_confidence: str | None
    received_at_utc: str


@dataclass(frozen=True)
class WalletRpcSignatureV1:
    chain: str
    commitment: str
    signature: str
    slot: int
    block_time: int | None
    transaction_index: int | None
    discovered_at_utc: str
    last_rpc_attempt_at_utc: str | None
    last_hydrated_at_utc: str | None
    rpc_attempt_count: int
    next_attempt_at_utc: str | None
    last_error_code: str | None


@dataclass(frozen=True)
class WalletRpcGenerationSignatureV1:
    generation_id: str
    chain: str
    commitment: str
    signature: str
    history_position: int
    slot: int
    block_time: int | None
    transaction_index: int | None


@dataclass(frozen=True)
class WalletRpcObligationV1:
    obligation_id: str
    generation_id: str
    stream_id: str
    chain: str
    commitment: str
    signature: str
    wallet_address: str
    kind: str
    scope_key: str
    lane: str
    history_position: int
    state: str
    attempt_count: int
    next_attempt_at_utc: str | None
    last_error_code: str | None
    discovered_at_utc: str
    completion_code: str | None
    completed_at_utc: str | None


@dataclass(frozen=True)
class WalletRpcRequiredFunctionalReceiptV1:
    obligation_id: str
    functional_role: str
    database_instance_id: str
    receipt_sequence: int
    receipt_hash: str
    effect_kind: str
    source_chain: str
    source_signature: str
    source_wallets_json: str
    source_scope_key: str | None

    @property
    def provenance(self):
        wallets = json.loads(self.source_wallets_json)
        if not isinstance(wallets, list):
            raise ValueError("required receipt source wallets must be an array")
        return FunctionalEffectProvenanceV1(
            self.source_chain, self.source_signature, tuple(wallets),
            self.source_scope_key)


@dataclass(frozen=True)
class WalletRpcHydrationObligationV1:
    """One durable obligation plus the facts needed by the V6.3 scheduler."""

    obligation_id: str
    generation_id: str
    generation_number: int
    generation_state: str
    stream_id: str
    stream_purpose: str
    chain: str
    commitment: str
    signature: str
    slot: int
    transaction_index: int | None
    wallet_address: str
    kind: str
    scope_key: str
    lane: str
    history_position: int
    state: str
    attempt_count: int
    next_attempt_at_utc: str | None
    discovered_at_utc: str
    signature_last_hydrated_at_utc: str | None
    signature_rpc_attempt_count: int
    signature_next_attempt_at_utc: str | None


def wallet_rpc_chronology_key(row):
    """Return the canonical oldest-first V6 processing order for one task."""
    if not isinstance(row, WalletRpcHydrationObligationV1):
        raise ValueError("hydration obligation required")
    purpose_order = {
        "LINEAGE_BOOTSTRAP": 0,
        "SEED": 1,
        "LINEAGE_LIVE": 2,
    }
    transaction_index = (
        -1 if row.transaction_index is None else row.transaction_index)
    return (
        row.slot,
        purpose_order[row.stream_purpose],
        row.stream_id,
        row.generation_number,
        -row.history_position,
        transaction_index,
        row.signature,
        row.obligation_id,
    )


def wallet_rpc_lineage_chronology_key(row):
    """Return durable lineage order; provider slot is validation evidence.

    Bootstrap generations precede live generations.  Within either stream,
    generation number and provider history position are authoritative.  Slot,
    transaction index and identities only make the final ordering total; they
    can never move a later durable generation ahead of its predecessor.
    """
    if not isinstance(row, WalletRpcHydrationObligationV1):
        raise ValueError("hydration obligation required")
    if row.kind != "LINEAGE" or row.stream_purpose not in {
            "LINEAGE_BOOTSTRAP", "LINEAGE_LIVE"}:
        raise ValueError("lineage hydration obligation required")
    purpose_order = {
        "LINEAGE_BOOTSTRAP": 0,
        "LINEAGE_LIVE": 1,
    }
    transaction_index = (
        -1 if row.transaction_index is None else row.transaction_index)
    return (
        purpose_order[row.stream_purpose],
        row.generation_number,
        -row.history_position,
        row.slot,
        transaction_index,
        row.signature,
        row.stream_id,
        row.obligation_id,
    )


def wallet_rpc_lineage_head_ids(rows):
    """Select the sole chronological LINEAGE head per wallet and scope."""
    heads = {}
    for row in rows:
        if not isinstance(row, WalletRpcHydrationObligationV1):
            raise ValueError("hydration obligations required")
        if row.kind != "LINEAGE":
            continue
        key = (row.chain, row.commitment, row.wallet_address, row.scope_key)
        current = heads.get(key)
        if (current is None or
                wallet_rpc_lineage_chronology_key(row) <
                wallet_rpc_lineage_chronology_key(current)):
            heads[key] = row
    return frozenset(item.obligation_id for item in heads.values())


@dataclass(frozen=True)
class WalletRpcSchedulerStateV1:
    scheduler_key: str
    last_wallet_address: str | None
    live_deficit: int
    backlog_deficit: int
    scheduler_version: str
    updated_at_utc: str
    last_stream_id: str | None = None


@dataclass(frozen=True)
class WalletRpcAdmissionStateV1:
    wallet_address: str
    admission_state: str
    admitted_pending: int
    hydration_pending: int
    processing_pending: int
    retry_wait: int
    blocked: int
    signatures_pending: int
    oldest_pending_age_seconds: int
    arrival_rate: float
    completion_rate: float
    pause_count: int
    throttle_count: int
    seconds_paused: float
    admitted_total: int
    completed_total: int
    low_water_mark: int
    high_water_mark: int
    discovery_page_depth: int
    observed_at_utc: str
    schema_version: str = ADMISSION_STATE_VERSION

    def __post_init__(self):
        object.__setattr__(
            self, "wallet_address", solana_address(self.wallet_address))
        if self.admission_state not in ADMISSION_STATES:
            raise ValueError("unsupported wallet RPC admission state")
        for name in (
                "admitted_pending", "hydration_pending",
                "processing_pending", "retry_wait", "blocked",
                "signatures_pending", "oldest_pending_age_seconds",
                "pause_count", "throttle_count", "admitted_total",
                "completed_total", "low_water_mark", "high_water_mark",
                "discovery_page_depth"):
            value = getattr(self, name)
            if type(value) is not int or value < 0:
                raise ValueError(
                    f"admission {name.replace('_', ' ')} must be a "
                    "nonnegative integer")
        if (self.low_water_mark < 1 or
                self.high_water_mark <= self.low_water_mark):
            raise ValueError("admission watermarks are invalid")
        for name in ("arrival_rate", "completion_rate", "seconds_paused"):
            value = getattr(self, name)
            if (not isinstance(value, (int, float)) or
                    isinstance(value, bool) or not math.isfinite(value) or
                    value < 0):
                raise ValueError(
                    f"admission {name.replace('_', ' ')} must be finite and "
                    "nonnegative")
            object.__setattr__(self, name, float(value))
        object.__setattr__(self, "observed_at_utc", _utc(
            self.observed_at_utc))
        if self.schema_version != ADMISSION_STATE_VERSION:
            raise ValueError("unsupported wallet RPC admission state schema")

    def to_dict(self):
        return asdict(self)


class WalletRpcCatchupStoreV1:
    """Dedicated V6.1 queue state; no runtime integration or RPC behavior."""

    def __init__(self, path: str | Path):
        path = Path(path) if str(path) != ":memory:" else path
        if isinstance(path, Path):
            path.parent.mkdir(parents=True, exist_ok=True)
        self.database_path = (
            ":memory:" if str(path) == ":memory:" else str(path.resolve()))
        self.schema_version = SCHEMA_VERSION
        self._connection = sqlite3.connect(str(path))
        self._connection.row_factory = sqlite3.Row
        self._connection.execute("PRAGMA foreign_keys=ON")
        try:
            existing = {row[0] for row in self._connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'")}
            if existing - _TABLES:
                raise ValueError("wallet RPC catch-up requires a dedicated database")
            if existing:
                if existing != _TABLES:
                    raise ValueError(
                        "incompatible wallet RPC work DB requires an explicit "
                        "offline migration; automatic migration is disabled")
                metadata = self._connection.execute("""
                    SELECT schema_version FROM wallet_rpc_schema_metadata_v1
                     WHERE metadata_key='schema'
                """).fetchone()
                if metadata is None or metadata[0] != SCHEMA_VERSION:
                    raise ValueError(
                        "incompatible wallet RPC work DB schema version; "
                        "explicit offline migration required")
                catalog = tuple(self._connection.execute("""
                    SELECT kind,completion_code,semantic_class,requires_effects
                      FROM wallet_rpc_completion_code_v1
                     ORDER BY kind,completion_code
                """))
                expected_catalog = tuple(sorted(COMPLETION_CODE_CATALOG))
                if tuple(tuple(row) for row in catalog) != expected_catalog:
                    raise ValueError(
                        "wallet RPC completion catalog contradicts schema")
                triggers = {row[0] for row in self._connection.execute(
                    "SELECT name FROM sqlite_master WHERE type='trigger'")}
                if triggers != _TRIGGERS:
                    raise ValueError(
                        "incomplete wallet RPC work DB schema requires an "
                        "explicit offline migration")
            else:
                self._connection.executescript(SCHEMA_SQL)
                self._connection.commit()
        except Exception:
            self._connection.close()
            raise

    @staticmethod
    def stream_id(chain, wallet_address, commitment, purpose, scope_key=""):
        return _identity(SCHEMA_VERSION, "stream", chain, wallet_address,
                         commitment, purpose, scope_key)

    def create_stream(self, *, chain, wallet_address, commitment, purpose,
                      now_utc, scope_key="", processed_high_signature=None,
                      processed_high_slot=None):
        chain = _required_text(chain, "chain")
        wallet_address = solana_address(wallet_address, "wallet address")
        _choice(commitment, COMMITMENTS, "commitment")
        _choice(purpose, STREAM_PURPOSES, "stream purpose")
        if not isinstance(scope_key, str):
            raise ValueError("stream scope key must be a string")
        if purpose == "SEED" and scope_key != "":
            raise ValueError("seed streams require an empty scope")
        now = _utc(now_utc)
        if (processed_high_signature is None) != (processed_high_slot is None):
            raise ValueError("processed signature and slot must be provided together")
        if processed_high_signature is not None:
            processed_high_signature = solana_signature(processed_high_signature)
            if type(processed_high_slot) is not int or processed_high_slot < 0:
                raise ValueError("processed slot must be a nonnegative integer")
        stream_id = self.stream_id(
            chain, wallet_address, commitment, purpose, scope_key)
        existing = self.get_stream(stream_id)
        if existing is not None:
            expected = (chain, wallet_address, commitment, purpose, scope_key,
                        processed_high_signature, processed_high_slot,
                        None, None)
            actual = (existing.chain, existing.wallet_address,
                      existing.commitment, existing.purpose, existing.scope_key,
                      existing.processed_high_signature,
                      existing.processed_high_slot,
                      existing.activation_proof_kind,
                      existing.activation_proof_confidence)
            if actual != expected:
                raise WalletRpcCatchupStateError(
                    "existing stream contradicts requested initialization")
            return existing
        with self._connection:
            self._connection.execute("""
                INSERT INTO wallet_rpc_discovery_stream_v1(
                    stream_id,chain,wallet_address,commitment,purpose,scope_key,state,
                    processed_high_signature,processed_high_slot,
                    discovered_high_signature,discovered_high_slot,
                    generation_number,updated_at_utc,schema_version)
                VALUES(?,?,?,?,?,?,'IDLE',?,?,?,?,0,?,?)
            """, (stream_id, chain, wallet_address, commitment, purpose, scope_key,
                  processed_high_signature, processed_high_slot,
                  processed_high_signature, processed_high_slot,
                  now, SCHEMA_VERSION))
        return self.get_stream(stream_id)

    def prepare_from_now_stream(
            self, *, chain, wallet_address, commitment, purpose, now_utc,
            scope_key=""):
        """Create a local fence before the first FROM_NOW provider request.

        If the process exits after the RPC response but before activation is
        finalized, restart sees this fence and conservatively queues history
        instead of silently treating a first new signature as already handled.
        """
        chain = _required_text(chain, "chain")
        wallet_address = solana_address(wallet_address, "wallet address")
        _choice(commitment, COMMITMENTS, "commitment")
        _choice(purpose, STREAM_PURPOSES, "stream purpose")
        if not isinstance(scope_key, str):
            raise ValueError("stream scope key must be a string")
        if purpose == "SEED" and scope_key != "":
            raise ValueError("seed streams require an empty scope")
        now = _utc(now_utc)
        stream_id = self.stream_id(
            chain, wallet_address, commitment, purpose, scope_key)
        existing = self.get_stream(stream_id)
        if existing is not None:
            expected = (
                chain, wallet_address, commitment, purpose, scope_key,
                None, None, "FROM_NOW_PENDING_HEAD", "LOCAL_DURABLE_FENCE",
            )
            actual = (
                existing.chain, existing.wallet_address,
                existing.commitment, existing.purpose, existing.scope_key,
                existing.processed_high_signature,
                existing.processed_high_slot,
                existing.activation_proof_kind,
                existing.activation_proof_confidence,
            )
            if actual != expected:
                raise WalletRpcCatchupStateError(
                    "existing stream contradicts pending FROM_NOW activation")
            return existing
        with self._connection:
            self._connection.execute("""
                INSERT INTO wallet_rpc_discovery_stream_v1(
                    stream_id,chain,wallet_address,commitment,purpose,scope_key,
                    state,activation_proof_kind,
                    activation_proof_confidence,activation_fence_at_utc,
                    empty_head_observation_count,generation_number,
                    updated_at_utc,schema_version)
                VALUES(?,?,?,?,?,?,'IDLE','FROM_NOW_PENDING_HEAD',
                       'LOCAL_DURABLE_FENCE',?,0,0,?,?)
            """, (stream_id, chain, wallet_address, commitment, purpose,
                  scope_key, now, now, SCHEMA_VERSION))
        return self.get_stream(stream_id)

    def complete_from_now_empty_activation(self, stream_id, *, now_utc):
        """Atomically convert a prepared fence into an observed empty head."""
        now = _utc(now_utc)
        stream = self.get_stream(stream_id)
        if stream is None:
            raise ValueError("unknown discovery stream")
        if stream.activation_proof_kind == "FROM_NOW_EMPTY_HEAD":
            return self.record_from_now_empty_observation(
                stream_id, now_utc=now)
        if (stream.activation_proof_kind != "FROM_NOW_PENDING_HEAD" or
                stream.processed_high_signature is not None or
                stream.discovered_high_signature is not None or
                self.get_scanning_generation(stream_id) is not None):
            raise WalletRpcCatchupStateError(
                "empty activation requires a pending FROM_NOW fence")
        with self._connection:
            self._connection.execute("""
                UPDATE wallet_rpc_discovery_stream_v1
                   SET activation_proof_kind='FROM_NOW_EMPTY_HEAD',
                       activation_proof_confidence='PROVIDER_ASSUMED',
                       activation_observed_at_utc=?,
                       empty_head_observation_count=1,updated_at_utc=?
                 WHERE stream_id=?
            """, (now, now, stream_id))
        return self.get_stream(stream_id)

    def complete_from_now_nonempty_activation(
            self, stream_id, *, head_signature, head_slot, now_utc):
        """Atomically anchor a successful initial nonempty FROM_NOW poll."""
        signature = solana_signature(head_signature)
        if type(head_slot) is not int or head_slot < 0:
            raise ValueError("head slot must be a nonnegative integer")
        now = _utc(now_utc)
        stream = self.get_stream(stream_id)
        if (stream is None or
                stream.activation_proof_kind != "FROM_NOW_PENDING_HEAD" or
                stream.processed_high_signature is not None or
                stream.discovered_high_signature is not None or
                self.get_scanning_generation(stream_id) is not None):
            raise WalletRpcCatchupStateError(
                "nonempty activation requires a pending FROM_NOW fence")
        with self._connection:
            self._connection.execute("""
                UPDATE wallet_rpc_discovery_stream_v1
                   SET processed_high_signature=?,processed_high_slot=?,
                       discovered_high_signature=?,discovered_high_slot=?,
                       activation_proof_kind='FROM_NOW_NONEMPTY_HEAD',
                       activation_proof_confidence='PROVIDER_ASSUMED',
                       activation_observed_at_utc=?,updated_at_utc=?
                 WHERE stream_id=?
            """, (signature, head_slot, signature, head_slot,
                  now, now, stream_id))
        return self.get_stream(stream_id)

    def record_from_now_empty_observation(self, stream_id, *, now_utc):
        """Durably count a repeated empty response for an activated stream."""
        now = _utc(now_utc)
        stream = self.get_stream(stream_id)
        if (stream is None or
                stream.activation_proof_kind != "FROM_NOW_EMPTY_HEAD" or
                stream.discovered_high_signature is not None or
                self.get_scanning_generation(stream_id) is not None):
            raise WalletRpcCatchupStateError(
                "empty-head observation requires an unanchored FROM_NOW stream")
        with self._connection:
            self._connection.execute("""
                UPDATE wallet_rpc_discovery_stream_v1
                   SET empty_head_observation_count=
                           empty_head_observation_count+1,
                       updated_at_utc=?
                 WHERE stream_id=?
            """, (now, stream_id))
        return self.get_stream(stream_id)

    def initialize_stream_from_legacy_cursor(
            self, cursor, *, purpose, now_utc, scope_key=""):
        """Explicit idempotent import into a new/consistent queue; never clears work."""
        if not isinstance(cursor, SolanaWalletActivityCursorV1):
            raise ValueError("validated legacy activity cursor required")
        return self.create_stream(
            chain=cursor.chain, wallet_address=cursor.wallet_address,
            commitment=cursor.commitment, purpose=purpose,
            scope_key=scope_key, now_utc=now_utc,
            processed_high_signature=cursor.newest_seen_signature,
            processed_high_slot=cursor.newest_seen_slot)

    def get_stream(self, stream_id):
        row = self._connection.execute("""
            SELECT stream_id,chain,wallet_address,commitment,purpose,scope_key,state,
                   processed_high_signature,processed_high_slot,
                   discovered_high_signature,discovered_high_slot,
                   scan_before_signature,scan_high_signature,scan_high_slot,
                   boundary_signature,boundary_slot,boundary_time_utc,
                   activation_proof_kind,activation_proof_confidence,
                   activation_fence_at_utc,activation_observed_at_utc,
                   empty_head_observation_count,
                   generation_number,updated_at_utc
              FROM wallet_rpc_discovery_stream_v1 WHERE stream_id=?
        """, (stream_id,)).fetchone()
        return None if row is None else WalletRpcDiscoveryStreamV1(*row)

    def list_streams(self, *, wallet_address=None, purpose=None):
        clauses, parameters = [], []
        if wallet_address is not None:
            clauses.append("wallet_address=?")
            parameters.append(wallet_address)
        if purpose is not None:
            _choice(purpose, STREAM_PURPOSES, "stream purpose")
            clauses.append("purpose=?")
            parameters.append(purpose)
        sql = """
            SELECT stream_id,chain,wallet_address,commitment,purpose,scope_key,state,
                   processed_high_signature,processed_high_slot,
                   discovered_high_signature,discovered_high_slot,
                   scan_before_signature,scan_high_signature,scan_high_slot,
                   boundary_signature,boundary_slot,boundary_time_utc,
                   activation_proof_kind,activation_proof_confidence,
                   activation_fence_at_utc,activation_observed_at_utc,
                   empty_head_observation_count,
                   generation_number,updated_at_utc
              FROM wallet_rpc_discovery_stream_v1
        """
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY chain,wallet_address,commitment,purpose,scope_key"
        return tuple(WalletRpcDiscoveryStreamV1(*row) for row in
                     self._connection.execute(sql, parameters))

    def open_generation(self, stream_id, *, now_utc,
                        boundary_slot=None, boundary_time_utc=None,
                        identity_material=None, durable_generation_id=None):
        stream = self.get_stream(stream_id)
        if stream is None:
            raise ValueError("unknown discovery stream")
        if boundary_slot is not None and (
                type(boundary_slot) is not int or boundary_slot < 0):
            raise ValueError("boundary slot must be a nonnegative integer or None")
        boundary_time = None if boundary_time_utc is None else _utc(boundary_time_utc)
        now = _utc(now_utc)
        if durable_generation_id is not None:
            if (not isinstance(durable_generation_id, str) or
                    not re.fullmatch(r"[0-9a-f]{64}", durable_generation_id)):
                raise ValueError("durable generation ID must be SHA-256")
            if identity_material is not None:
                raise ValueError(
                    "durable generation ID and identity material are exclusive")
        elif identity_material is not None:
            try:
                json.dumps(identity_material, ensure_ascii=False,
                           separators=(",", ":"), sort_keys=True)
            except (TypeError, ValueError) as exc:
                raise ValueError(
                    "generation identity material must be JSON") from exc
        blocked = self._connection.execute("""
            SELECT 1 FROM wallet_rpc_generation_v1
             WHERE stream_id=? AND state='BLOCKED' LIMIT 1
        """, (stream_id,)).fetchone()
        if blocked is not None:
            raise WalletRpcCatchupStateError(
                "blocked discovery stream cannot open another generation")
        existing = self._connection.execute("""
            SELECT generation_id FROM wallet_rpc_generation_v1
             WHERE stream_id=? AND state='SCANNING'
        """, (stream_id,)).fetchone()
        if existing is not None:
            if boundary_slot is not None and boundary_slot != stream.boundary_slot:
                raise WalletRpcCatchupStateError(
                    "open generation has a different slot boundary")
            if boundary_time is not None and boundary_time != stream.boundary_time_utc:
                raise WalletRpcCatchupStateError(
                    "open generation has a different time boundary")
            return self.get_generation(existing[0])
        number = stream.generation_number + 1
        low_boundary = stream.discovered_high_signature
        generation_id = durable_generation_id or _identity(
            SCHEMA_VERSION,
            ("generation/content-v2" if identity_material is not None
             else "generation/interval-v2"),
            stream_id, number, low_boundary, boundary_slot, boundary_time,
            identity_material if identity_material is not None else now)
        with self._connection:
            self._connection.execute("""
                INSERT INTO wallet_rpc_generation_v1(
                    generation_id,stream_id,generation_number,
                    low_boundary_signature,state,created_at_utc,schema_version)
                VALUES(?,?,?,?,'SCANNING',?,?)
            """, (generation_id, stream_id, number, low_boundary,
                  now, SCHEMA_VERSION))
            self._connection.execute("""
                UPDATE wallet_rpc_discovery_stream_v1
                   SET state='SCANNING',scan_before_signature=NULL,
                       scan_high_signature=NULL,scan_high_slot=NULL,
                       boundary_signature=?,boundary_slot=?,boundary_time_utc=?,
                       generation_number=?,updated_at_utc=?
                 WHERE stream_id=?
            """, (low_boundary, boundary_slot, boundary_time, number,
                  now, stream_id))
        return self.get_generation(generation_id)

    def get_generation(self, generation_id):
        row = self._connection.execute("""
            SELECT generation_id,stream_id,generation_number,
                   low_boundary_signature,high_signature,high_slot,state,
                   discovered_count,created_at_utc,sealed_at_utc,seal_reason,
                   boundary_proof_kind,boundary_proof_confidence,
                   boundary_proof_page_id,
                   committed_at_utc
              FROM wallet_rpc_generation_v1 WHERE generation_id=?
        """, (generation_id,)).fetchone()
        return None if row is None else WalletRpcGenerationV1(*row)

    def list_generations(self, *, stream_id=None, states=None):
        clauses, parameters = [], []
        if stream_id is not None:
            clauses.append("stream_id=?")
            parameters.append(stream_id)
        if states is not None:
            states = tuple(states)
            if not states or any(state not in GENERATION_STATES for state in states):
                raise ValueError("validated generation states required")
            clauses.append("state IN (" + ",".join("?" for _ in states) + ")")
            parameters.extend(states)
        sql = """
            SELECT generation_id,stream_id,generation_number,
                   low_boundary_signature,high_signature,high_slot,state,
                   discovered_count,created_at_utc,sealed_at_utc,seal_reason,
                   boundary_proof_kind,boundary_proof_confidence,
                   boundary_proof_page_id,
                   committed_at_utc
              FROM wallet_rpc_generation_v1
        """
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY stream_id,generation_number"
        return tuple(WalletRpcGenerationV1(*row) for row in
                     self._connection.execute(sql, parameters))

    def get_boundary_promotion(self, generation_id):
        row = self._connection.execute("""
            SELECT promotion_id,generation_id,prior_proof_kind,
                   prior_proof_confidence,prior_proof_page_id,
                   promoted_proof_kind,promoted_proof_confidence,
                   evidence_signature,evidence_slot,evidence_time_utc,
                   evidence_digest,promoted_at_utc
              FROM wallet_rpc_boundary_proof_promotion_v1
             WHERE generation_id=?
        """, (generation_id,)).fetchone()
        return (None if row is None else
                WalletRpcBoundaryProofPromotionV1(*row))

    def promote_boundary_proof(
            self, generation_id, evidence, *, now_utc):
        """Durably promote provider-assumed evidence using a new proof.

        Promotion is deliberately not discovery automation.  A future
        reconciler must supply a separately fingerprinted explicit boundary
        that agrees with the generation's immutable durable boundary.
        """
        if not isinstance(evidence, WalletRpcBoundaryPromotionEvidenceV1):
            raise ValueError("validated boundary promotion evidence required")
        now = _utc(now_utc)
        generation = self.get_generation(generation_id)
        if generation is None:
            raise ValueError("unknown generation")
        existing = self.get_boundary_promotion(generation_id)
        expected = (
            evidence.proof.kind, evidence.proof.confidence,
            evidence.signature, evidence.slot, evidence.time_utc,
            evidence.evidence_digest,
        )
        if existing is not None:
            actual = (
                existing.promoted_proof_kind,
                existing.promoted_proof_confidence,
                existing.evidence_signature, existing.evidence_slot,
                existing.evidence_time_utc, existing.evidence_digest,
            )
            if actual != expected:
                raise WalletRpcCatchupStateError(
                    "boundary already has a contradictory promotion")
            if (generation.boundary_proof_kind != evidence.proof.kind or
                    generation.boundary_proof_confidence != "VERIFIED"):
                raise WalletRpcCatchupStateError(
                    "boundary promotion audit contradicts generation")
            return generation
        if generation.state not in {"SEALED", "DRAINING"}:
            raise WalletRpcCatchupStateError(
                "only an uncommitted sealed boundary can be promoted")
        if (generation.boundary_proof_confidence != "PROVIDER_ASSUMED" or
                generation.boundary_proof_kind not in
                PROVIDER_ASSUMED_BOUNDARY_PROOF_KINDS or
                generation.boundary_proof_page_id is None):
            raise WalletRpcCatchupStateError(
                "generation does not have a provider-assumed boundary")
        stream = self.get_stream(generation.stream_id)
        matches = (
            (evidence.proof.kind == "EXPLICIT_SIGNATURE_BOUNDARY" and
             evidence.signature == generation.low_boundary_signature) or
            (evidence.proof.kind == "EXPLICIT_SLOT_BOUNDARY" and
             evidence.slot == stream.boundary_slot) or
            (evidence.proof.kind == "EXPLICIT_TIME_BOUNDARY" and
             evidence.time_utc == stream.boundary_time_utc)
        )
        if not matches:
            raise WalletRpcCatchupStateError(
                "new boundary proof contradicts durable boundary")
        prior_digest = self._connection.execute("""
            SELECT response_ordered_digest FROM wallet_rpc_discovery_page_v1
             WHERE page_id=?
        """, (generation.boundary_proof_page_id,)).fetchone()
        if (prior_digest is None or
                evidence.evidence_digest == prior_digest[0]):
            raise WalletRpcCatchupStateError(
                "boundary promotion requires new corroborating evidence")
        promotion_id = _identity(
            SCHEMA_VERSION, "boundary-promotion", generation_id,
            evidence.proof.kind, evidence.evidence_digest)
        with self._connection:
            self._connection.execute("""
                INSERT INTO wallet_rpc_boundary_proof_promotion_v1(
                    promotion_id,generation_id,prior_proof_kind,
                    prior_proof_confidence,prior_proof_page_id,
                    promoted_proof_kind,promoted_proof_confidence,
                    evidence_signature,evidence_slot,evidence_time_utc,
                    evidence_digest,promoted_at_utc,schema_version)
                VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)
            """, (
                promotion_id, generation_id,
                generation.boundary_proof_kind,
                generation.boundary_proof_confidence,
                generation.boundary_proof_page_id,
                evidence.proof.kind, evidence.proof.confidence,
                evidence.signature, evidence.slot, evidence.time_utc,
                evidence.evidence_digest, now, SCHEMA_VERSION,
            ))
            self._connection.execute("""
                UPDATE wallet_rpc_generation_v1
                   SET boundary_proof_kind=?,boundary_proof_confidence=?
                 WHERE generation_id=?
            """, (evidence.proof.kind, evidence.proof.confidence,
                  generation_id))
        return self.get_generation(generation_id)

    def get_scanning_generation(self, stream_id):
        row = self._connection.execute("""
            SELECT generation_id FROM wallet_rpc_generation_v1
             WHERE stream_id=? AND state='SCANNING'
        """, (stream_id,)).fetchone()
        return None if row is None else self.get_generation(row[0])

    def list_generation_signatures(self, generation_id):
        rows = self._connection.execute("""
            SELECT relation.generation_id,relation.chain,relation.commitment,
                   relation.signature,relation.history_position,signature.slot,
                   signature.block_time,signature.transaction_index
              FROM wallet_rpc_generation_signature_v1 relation
              JOIN wallet_rpc_signature_v1 signature
                ON signature.chain=relation.chain
               AND signature.commitment=relation.commitment
               AND signature.signature=relation.signature
             WHERE relation.generation_id=?
             ORDER BY relation.history_position
        """, (generation_id,)).fetchall()
        return tuple(WalletRpcGenerationSignatureV1(*row) for row in rows)

    def list_discovery_pages(self, generation_id):
        rows = self._connection.execute("""
            SELECT page_id,generation_id,page_ordinal,
                   requested_before_signature,outgoing_before_signature,
                   response_signature_count,response_ordered_digest,
                   queued_signature_count,queued_ordered_digest,
                   boundary_proof_kind,boundary_proof_confidence,
                   received_at_utc
              FROM wallet_rpc_discovery_page_v1
             WHERE generation_id=? ORDER BY page_ordinal
        """, (generation_id,)).fetchall()
        return tuple(WalletRpcDiscoveryPageV1(*row) for row in rows)

    def get_signature(self, *, chain, commitment, signature):
        signature = solana_signature(signature)
        row = self._connection.execute("""
            SELECT chain,commitment,signature,slot,block_time,transaction_index,
                   discovered_at_utc,last_rpc_attempt_at_utc,last_hydrated_at_utc,
                   rpc_attempt_count,next_attempt_at_utc,last_error_code
              FROM wallet_rpc_signature_v1
             WHERE chain=? AND commitment=? AND signature=?
        """, (chain, commitment, signature)).fetchone()
        return None if row is None else WalletRpcSignatureV1(*row)

    def signature_count(self):
        return int(self._connection.execute(
            "SELECT COUNT(*) FROM wallet_rpc_signature_v1").fetchone()[0])

    def generation_signature_count(self, generation_id):
        return int(self._connection.execute("""
            SELECT COUNT(*) FROM wallet_rpc_generation_signature_v1
             WHERE generation_id=?
        """, (generation_id,)).fetchone()[0])

    def _insert_or_validate_signature(self, *, chain, commitment, item, now):
        row = self._connection.execute("""
            SELECT slot,block_time,transaction_index
              FROM wallet_rpc_signature_v1
             WHERE chain=? AND commitment=? AND signature=?
        """, (chain, commitment, item.signature)).fetchone()
        if row is not None:
            if row["slot"] != item.slot:
                raise WalletRpcCatchupStateError(
                    "signature slot contradicts persisted discovery")
            for column, value in (("block_time", item.block_time),
                                  ("transaction_index", item.transaction_index)):
                if row[column] is not None and value is not None and row[column] != value:
                    raise WalletRpcCatchupStateError(
                        f"signature {column} contradicts persisted discovery")
            self._connection.execute("""
                UPDATE wallet_rpc_signature_v1
                   SET block_time=COALESCE(block_time,?),
                       transaction_index=COALESCE(transaction_index,?)
                 WHERE chain=? AND commitment=? AND signature=?
            """, (item.block_time, item.transaction_index,
                  chain, commitment, item.signature))
            return
        self._connection.execute("""
            INSERT INTO wallet_rpc_signature_v1(
                chain,commitment,signature,slot,block_time,transaction_index,
                discovered_at_utc,schema_version)
            VALUES(?,?,?,?,?,?,?,?)
        """, (chain, commitment, item.signature, item.slot, item.block_time,
              item.transaction_index, now, SCHEMA_VERSION))

    def _insert_or_validate_obligation(self, *, generation, stream, item,
                                       spec, position, now):
        obligation_id = _identity(
            SCHEMA_VERSION, "obligation", generation.stream_id,
            item.signature, spec.kind, spec.scope_key)
        row = self._connection.execute("""
            SELECT obligation_id,generation_id,stream_id,chain,commitment,
                   signature,wallet_address,kind,scope_key,lane,history_position
              FROM wallet_rpc_obligation_v1
             WHERE stream_id=? AND signature=? AND kind=? AND scope_key=?
        """, (generation.stream_id, item.signature,
              spec.kind, spec.scope_key)).fetchone()
        expected = (
            obligation_id, generation.generation_id, generation.stream_id,
            stream.chain, stream.commitment, item.signature,
            stream.wallet_address, spec.kind, spec.scope_key, spec.lane, position,
        )
        if row is not None:
            if tuple(row) != expected:
                raise WalletRpcCatchupStateError(
                    "obligation identity contradicts persisted discovery")
            return
        self._connection.execute("""
            INSERT INTO wallet_rpc_obligation_v1(
                obligation_id,generation_id,stream_id,chain,commitment,
                signature,wallet_address,kind,scope_key,lane,
                history_position,state,discovered_at_utc,schema_version)
            VALUES(?,?,?,?,?,?,?,?,?,?,?,'PENDING',?,?)
        """, (*expected, now, SCHEMA_VERSION))

    @staticmethod
    def _page_item(item):
        return WalletRpcDiscoveryPageItemV1(
            item.signature, item.slot, item.block_time,
            item.transaction_index)

    @staticmethod
    def _queued_page_digest(items):
        return _ordered_digest(tuple(
            (
                item.signature, item.slot, item.block_time,
                item.transaction_index,
                tuple((spec.kind, spec.scope_key, spec.lane)
                      for spec in item.obligations),
            )
            for item in items
        ))

    @staticmethod
    def _response_page_digest(items):
        return _ordered_digest(tuple(item.digest_payload() for item in items))

    @staticmethod
    def _validate_boundary_proof(reason, proof, generation, stream):
        _choice(reason, GENERATION_SEAL_REASONS, "generation seal reason")
        if not isinstance(proof, WalletRpcBoundaryProofV1):
            raise ValueError("validated boundary proof required")
        allowed = {
            "LOW_BOUNDARY_REACHED": {
                ("EXPLICIT_SIGNATURE_BOUNDARY", "VERIFIED"),
                ("EMPTY_UNTIL_RESPONSE", "PROVIDER_ASSUMED"),
            },
            "PROVIDER_EXHAUSTED": {
                ("EMPTY_PROVIDER_EXHAUSTION", "PROVIDER_ASSUMED"),
            },
            "SLOT_BOUNDARY_REACHED": {
                ("EXPLICIT_SLOT_BOUNDARY", "VERIFIED"),
            },
            "TIME_BOUNDARY_REACHED": {
                ("EXPLICIT_TIME_BOUNDARY", "VERIFIED"),
            },
            "FROM_NOW_ACTIVATION_FENCE": {
                ("FROM_NOW_ACTIVATION_FENCE_EXHAUSTION", "PROVIDER_ASSUMED"),
            },
        }
        if (proof.kind, proof.confidence) not in allowed[reason]:
            raise WalletRpcCatchupStateError(
                "boundary proof contradicts generation seal reason")
        if (reason == "LOW_BOUNDARY_REACHED" and
                generation.low_boundary_signature is None):
            raise WalletRpcCatchupStateError(
                "signature boundary proof requires a low boundary")
        if (reason == "PROVIDER_EXHAUSTED" and
                generation.low_boundary_signature is not None):
            raise WalletRpcCatchupStateError(
                "provider exhaustion cannot prove a signature boundary")
        if reason == "SLOT_BOUNDARY_REACHED" and stream.boundary_slot is None:
            raise WalletRpcCatchupStateError(
                "slot boundary proof requires a durable slot boundary")
        if (reason == "TIME_BOUNDARY_REACHED" and
                stream.boundary_time_utc is None):
            raise WalletRpcCatchupStateError(
                "time boundary proof requires a durable time boundary")
        if (reason == "FROM_NOW_ACTIVATION_FENCE" and
                (generation.low_boundary_signature is not None or
                 stream.activation_proof_kind not in {
                     "FROM_NOW_PENDING_HEAD", "FROM_NOW_EMPTY_HEAD"})):
            raise WalletRpcCatchupStateError(
                "FROM_NOW boundary requires its durable activation fence")

    @staticmethod
    def _validate_boundary_page_evidence(
            proof, generation, stream, page_items, queued_count):
        empty_kinds = {
            "EMPTY_UNTIL_RESPONSE", "EMPTY_PROVIDER_EXHAUSTION",
            "FROM_NOW_ACTIVATION_FENCE_EXHAUSTION",
        }
        if proof.kind in empty_kinds:
            if page_items:
                raise WalletRpcCatchupStateError(
                    "empty boundary proof contains provider rows")
            return
        excluded = page_items[queued_count:]
        if not excluded:
            raise WalletRpcCatchupStateError(
                "explicit boundary proof has no excluded provider evidence")
        if proof.kind == "EXPLICIT_SIGNATURE_BOUNDARY":
            if (excluded != page_items[-1:] or
                    excluded[0].signature != generation.low_boundary_signature):
                raise WalletRpcCatchupStateError(
                    "explicit signature proof does not end at its boundary")
            return
        if proof.kind == "EXPLICIT_SLOT_BOUNDARY":
            if (stream.boundary_slot is None or
                    any(item.slot >= stream.boundary_slot for item in excluded)):
                raise WalletRpcCatchupStateError(
                    "explicit slot proof does not cross its boundary")
            return
        if proof.kind == "EXPLICIT_TIME_BOUNDARY":
            if stream.boundary_time_utc is None:
                raise WalletRpcCatchupStateError(
                    "explicit time proof has no durable boundary")
            epoch = datetime.fromisoformat(
                stream.boundary_time_utc.replace("Z", "+00:00")).timestamp()
            if any(item.block_time is None or item.block_time >= epoch
                   for item in excluded):
                raise WalletRpcCatchupStateError(
                    "explicit time proof does not cross its boundary")
            return
        raise WalletRpcCatchupStateError("unsupported boundary page proof")

    def _seal_generation_in_transaction(
            self, generation, stream, *, reason, proof, proof_page_id, now):
        self._validate_boundary_proof(
            reason, proof, generation, stream)
        high = self._connection.execute("""
            SELECT relation.signature,signature.slot
              FROM wallet_rpc_generation_signature_v1 relation
              JOIN wallet_rpc_signature_v1 signature
                ON signature.chain=relation.chain
               AND signature.commitment=relation.commitment
               AND signature.signature=relation.signature
             WHERE relation.generation_id=?
             ORDER BY relation.history_position LIMIT 1
        """, (generation.generation_id,)).fetchone()
        if high is None:
            raise WalletRpcCatchupStateError(
                "only a nonempty scanning generation can be sealed")
        self._connection.execute("""
            UPDATE wallet_rpc_generation_v1
               SET high_signature=?,high_slot=?,state='SEALED',sealed_at_utc=?,
                   seal_reason=?,boundary_proof_kind=?,
                   boundary_proof_confidence=?,boundary_proof_page_id=?
             WHERE generation_id=?
        """, (high[0], high[1], now, reason, proof.kind,
              proof.confidence, proof_page_id, generation.generation_id))
        self._connection.execute("""
            UPDATE wallet_rpc_discovery_stream_v1
               SET state=CASE WHEN EXISTS(
                       SELECT 1 FROM wallet_rpc_generation_v1 blocked
                        WHERE blocked.stream_id=? AND blocked.state='BLOCKED'
                   ) THEN 'BLOCKED' ELSE 'SEALED' END,
                   discovered_high_signature=?,discovered_high_slot=?,
                   activation_proof_kind=CASE
                       WHEN activation_proof_kind='FROM_NOW_PENDING_HEAD'
                       THEN 'FROM_NOW_RECOVERED_FENCE'
                       ELSE activation_proof_kind END,
                   activation_proof_confidence=CASE
                       WHEN activation_proof_kind='FROM_NOW_PENDING_HEAD'
                       THEN 'PROVIDER_ASSUMED'
                       ELSE activation_proof_confidence END,
                   activation_observed_at_utc=CASE
                       WHEN activation_proof_kind='FROM_NOW_PENDING_HEAD'
                       THEN ? ELSE activation_observed_at_utc END,
                   scan_before_signature=NULL,updated_at_utc=?
             WHERE stream_id=?
        """, (stream.stream_id, high[0], high[1], now, now,
              stream.stream_id))

    def enqueue_discovery_page(
            self, generation_id, signatures, *, page_before_signature,
            next_before_signature, now_utc, page_items=None,
            boundary_proof=None, seal_reason=None):
        """Atomically persist exact page evidence, work, checkpoint and seal.

        A response replay is accepted only when its ordered response and queued
        payload digests exactly match the durable receipt whose outgoing
        checkpoint is being repeated.
        """
        signatures = tuple(signatures)
        if any(not isinstance(item, WalletRpcDiscoveredSignatureV1)
               for item in signatures):
            raise ValueError("validated discovery signatures required")
        unique_items = {}
        for item in signatures:
            prior = unique_items.setdefault(item.signature, item)
            if prior != item:
                raise WalletRpcCatchupStateError(
                    "duplicate page signature has contradictory discovery data")
        queued = tuple(unique_items.values())
        if page_items is None:
            page_items = tuple(self._page_item(item) for item in signatures)
        else:
            page_items = tuple(page_items)
        if any(not isinstance(item, WalletRpcDiscoveryPageItemV1)
               for item in page_items):
            raise ValueError("validated ordered provider page evidence required")
        if not queued and boundary_proof is None:
            raise ValueError(
                "an empty discovery page requires a boundary proof")
        if (boundary_proof is None) != (seal_reason is None):
            raise ValueError("boundary proof and seal reason must be provided together")
        if boundary_proof is not None and not isinstance(
                boundary_proof, WalletRpcBoundaryProofV1):
            raise ValueError("validated boundary proof required")

        queued_facts = tuple(self._page_item(item) for item in queued)
        if tuple(item.storage_payload() for item in
                 page_items[:len(queued_facts)]) != tuple(
                     item.storage_payload() for item in queued_facts):
            raise WalletRpcCatchupStateError(
                "queued signatures are not the ordered prefix of provider evidence")
        page_before = (None if page_before_signature is None else
                       solana_signature(page_before_signature))
        next_before = (None if next_before_signature is None else
                       solana_signature(next_before_signature))
        if queued and next_before != queued[-1].signature:
            raise ValueError(
                "pagination checkpoint must equal the queued page tail")
        if not queued and next_before != page_before:
            raise ValueError(
                "an empty queued page cannot advance the pagination checkpoint")
        now = _utc(now_utc)
        generation = self.get_generation(generation_id)
        if generation is None or generation.state != "SCANNING":
            raise WalletRpcCatchupStateError("generation is not open for discovery")
        stream = self.get_stream(generation.stream_id)
        replay = bool(queued and stream.scan_before_signature == next_before)
        if replay and boundary_proof is not None:
            raise WalletRpcCatchupStateError(
                "a replayed page cannot introduce a new boundary proof")
        if not replay and stream.scan_before_signature != page_before:
            raise WalletRpcCatchupStateError(
                "page does not continue the durable pagination checkpoint")
        if not replay and page_before is not None and any(
                item.signature == page_before for item in page_items):
            raise WalletRpcCatchupStateError(
                "provider page includes its exclusive before boundary")

        response_digest = self._response_page_digest(page_items)
        queued_digest = self._queued_page_digest(queued)
        if replay:
            receipt = self._connection.execute("""
                SELECT response_signature_count,response_ordered_digest,
                       queued_signature_count,queued_ordered_digest
                  FROM wallet_rpc_discovery_page_v1
                 WHERE generation_id=? AND outgoing_before_signature=?
                   AND queued_signature_count>0
                 ORDER BY page_ordinal DESC LIMIT 1
            """, (generation_id, next_before)).fetchone()
            expected = (
                len(page_items), response_digest, len(queued), queued_digest)
            if receipt is None or tuple(receipt) != expected:
                raise WalletRpcCatchupStateError(
                    "discovery page replay contradicts exact durable receipt")
            return generation

        if boundary_proof is not None:
            self._validate_boundary_proof(
                seal_reason, boundary_proof, generation, stream)
            self._validate_boundary_page_evidence(
                boundary_proof, generation, stream, page_items, len(queued))
        with self._connection:
            position_row = self._connection.execute("""
                SELECT COALESCE(MAX(history_position),-1)
                  FROM wallet_rpc_generation_signature_v1
                 WHERE generation_id=?
            """, (generation_id,)).fetchone()
            next_position = int(position_row[0]) + 1
            for item in queued:
                self._insert_or_validate_signature(
                    chain=stream.chain, commitment=stream.commitment,
                    item=item, now=now)
                relation = self._connection.execute("""
                    SELECT history_position
                      FROM wallet_rpc_generation_signature_v1
                     WHERE generation_id=? AND signature=?
                """, (generation_id, item.signature)).fetchone()
                if relation is not None:
                    raise WalletRpcCatchupStateError(
                        "discovery page overlaps an earlier durable page")
                position = next_position
                next_position += 1
                self._connection.execute("""
                    INSERT INTO wallet_rpc_generation_signature_v1(
                        generation_id,chain,commitment,signature,history_position)
                    VALUES(?,?,?,?,?)
                """, (generation_id, stream.chain, stream.commitment,
                      item.signature, position))
                for spec in item.obligations:
                    self._insert_or_validate_obligation(
                        generation=generation, stream=stream, item=item,
                        spec=spec, position=position, now=now)

            high = self._connection.execute("""
                SELECT relation.signature,signature.slot
                  FROM wallet_rpc_generation_signature_v1 relation
                  JOIN wallet_rpc_signature_v1 signature
                    ON signature.chain=relation.chain
                   AND signature.commitment=relation.commitment
                   AND signature.signature=relation.signature
                 WHERE relation.generation_id=?
                 ORDER BY relation.history_position LIMIT 1
            """, (generation_id,)).fetchone()
            if high is None:
                raise WalletRpcCatchupStateError(
                    "boundary page cannot seal an empty generation")
            ordinal = int(self._connection.execute("""
                SELECT COALESCE(MAX(page_ordinal),-1)+1
                  FROM wallet_rpc_discovery_page_v1
                 WHERE generation_id=?
            """, (generation_id,)).fetchone()[0])
            page_id = _identity(
                SCHEMA_VERSION, "discovery-page", generation_id, ordinal)
            self._connection.execute("""
                INSERT INTO wallet_rpc_discovery_page_v1(
                    page_id,generation_id,page_ordinal,
                    requested_before_signature,outgoing_before_signature,
                    response_signature_count,response_ordered_digest,
                    queued_signature_count,queued_ordered_digest,
                    boundary_proof_kind,boundary_proof_confidence,
                    received_at_utc,schema_version)
                VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)
            """, (
                page_id, generation_id, ordinal, page_before, next_before,
                len(page_items), response_digest, len(queued), queued_digest,
                None if boundary_proof is None else boundary_proof.kind,
                None if boundary_proof is None else boundary_proof.confidence,
                now, SCHEMA_VERSION,
            ))
            self._connection.execute("""
                UPDATE wallet_rpc_discovery_stream_v1
                   SET scan_before_signature=?,scan_high_signature=?,
                       scan_high_slot=?,updated_at_utc=?
                 WHERE stream_id=?
            """, (next_before, high[0], high[1], now,
                  generation.stream_id))
            if boundary_proof is not None:
                self._seal_generation_in_transaction(
                    generation, stream, reason=seal_reason,
                    proof=boundary_proof, proof_page_id=page_id, now=now)
        return self.get_generation(generation_id)

    def seal_generation(self, generation_id, *, reason, proof, now_utc):
        """Persist a boundary-only receipt and seal in one transaction.

        Production discovery normally seals through ``enqueue_discovery_page``;
        this explicit API supports callers that obtain boundary evidence after
        the final nonempty page (most commonly an empty provider response).
        """
        generation = self.get_generation(generation_id)
        if generation is None:
            raise ValueError("unknown generation")
        if not isinstance(proof, WalletRpcBoundaryProofV1):
            raise ValueError("validated boundary proof required")
        if generation.state == "SEALED":
            if (generation.seal_reason != reason or
                    generation.boundary_proof_kind != proof.kind or
                    generation.boundary_proof_confidence != proof.confidence):
                raise WalletRpcCatchupStateError(
                    "sealed generation has a different boundary proof")
            return generation
        stream = self.get_stream(generation.stream_id)
        return self.enqueue_discovery_page(
            generation_id, (),
            page_before_signature=stream.scan_before_signature,
            next_before_signature=stream.scan_before_signature,
            page_items=(), boundary_proof=proof, seal_reason=reason,
            now_utc=now_utc)

    def list_obligations(self, *, generation_id=None, stream_id=None,
                         wallet_address=None,
                         states=None):
        clauses, parameters = [], []
        if generation_id is not None:
            clauses.append("obligation.generation_id=?")
            parameters.append(generation_id)
        if stream_id is not None:
            clauses.append("obligation.stream_id=?")
            parameters.append(stream_id)
        if wallet_address is not None:
            clauses.append("obligation.wallet_address=?")
            parameters.append(wallet_address)
        if states is not None:
            states = tuple(states)
            if not states or any(state not in OBLIGATION_STATES for state in states):
                raise ValueError("validated obligation states required")
            clauses.append(
                "obligation.state IN (" + ",".join("?" for _ in states) + ")")
            parameters.extend(states)
        sql = """
            SELECT obligation.obligation_id,obligation.generation_id,
                   obligation.stream_id,obligation.chain,obligation.commitment,
                   obligation.signature,obligation.wallet_address,
                   obligation.kind,obligation.scope_key,obligation.lane,
                   obligation.history_position,obligation.state,
                   obligation.attempt_count,obligation.next_attempt_at_utc,
                   obligation.last_error_code,obligation.discovered_at_utc,
                   obligation.completion_code,obligation.completed_at_utc
              FROM wallet_rpc_obligation_v1 obligation
              JOIN wallet_rpc_generation_v1 generation
                ON generation.generation_id=obligation.generation_id
        """
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += """ ORDER BY obligation.wallet_address,generation.generation_number,
                            obligation.history_position DESC,obligation.kind,
                            obligation.scope_key"""
        return tuple(WalletRpcObligationV1(*row)
                     for row in self._connection.execute(sql, parameters))

    def get_obligation(self, obligation_id):
        obligation_id = _required_text(obligation_id, "obligation ID")
        rows = tuple(WalletRpcObligationV1(*row) for row in
                     self._connection.execute("""
            SELECT obligation_id,generation_id,stream_id,chain,commitment,
                   signature,wallet_address,kind,scope_key,lane,
                   history_position,state,attempt_count,next_attempt_at_utc,
                   last_error_code,discovered_at_utc,completion_code,
                   completed_at_utc
              FROM wallet_rpc_obligation_v1 WHERE obligation_id=?
        """, (obligation_id,)))
        return None if not rows else rows[0]

    def list_pending_obligations(self, **filters):
        return self.list_obligations(
            states=("PENDING", "RETRY_WAIT"), **filters)

    def lineage_bootstrap_can_handoff(self, stream_id):
        """Return whether one scoped bootstrap has no unresolved authority.

        A processed watermark by itself is insufficient: every generation in
        the stream must be committed and every obligation must be DONE.  A
        generation-zero stream imported from an already processed scoped
        cursor is also complete when it is otherwise idle and empty.
        """
        stream = self.get_stream(stream_id)
        if stream is None:
            raise ValueError("unknown discovery stream")
        if stream.purpose != "LINEAGE_BOOTSTRAP" or not stream.scope_key:
            raise ValueError("scoped lineage bootstrap stream required")
        if (stream.state != "IDLE" or
                stream.processed_high_signature is None or
                not self.processed_watermark_is_authoritative(stream_id)):
            return False
        unresolved_generation = self._connection.execute("""
            SELECT 1 FROM wallet_rpc_generation_v1
             WHERE stream_id=? AND state<>'COMMITTED' LIMIT 1
        """, (stream_id,)).fetchone()
        unresolved_obligation = self._connection.execute("""
            SELECT 1 FROM wallet_rpc_obligation_v1
             WHERE stream_id=? AND state<>'DONE' LIMIT 1
        """, (stream_id,)).fetchone()
        return unresolved_generation is None and unresolved_obligation is None

    def block_lineage_slot_regressions(self, *, now_utc):
        """Durably block a later lineage generation whose slot regresses.

        Generation/purpose order remains authoritative.  Slot is corroborating
        evidence: a lower high slot in a later durable generation is a provider
        contradiction, never permission to process that generation first.
        """
        now = _utc(now_utc)
        rows = self._connection.execute("""
            SELECT generation.generation_id,generation.generation_number,
                   generation.high_slot,generation.state,
                   stream.stream_id,stream.chain,stream.commitment,
                   stream.wallet_address,stream.scope_key,stream.purpose,
                   stream.processed_high_slot
              FROM wallet_rpc_generation_v1 generation
              JOIN wallet_rpc_discovery_stream_v1 stream
                ON stream.stream_id=generation.stream_id
             WHERE stream.purpose IN ('LINEAGE_BOOTSTRAP','LINEAGE_LIVE')
               AND generation.high_slot IS NOT NULL
             ORDER BY stream.chain,stream.commitment,stream.wallet_address,
                      stream.scope_key,
                      CASE stream.purpose
                        WHEN 'LINEAGE_BOOTSTRAP' THEN 0 ELSE 1 END,
                      generation.generation_number
        """).fetchall()
        previous = {}
        regressions = []
        for row in rows:
            key = (row["chain"], row["commitment"],
                   row["wallet_address"], row["scope_key"])
            prior = previous.get(key)
            prior_slot = (None if prior is None else prior["high_slot"])
            if (prior_slot is None and row["generation_number"] == 1 and
                    row["state"] != "COMMITTED"):
                prior_slot = row["processed_high_slot"]
            if prior_slot is not None and row["high_slot"] < prior_slot:
                if row["state"] == "COMMITTED":
                    raise WalletRpcCatchupStateError(
                        "committed lineage generation has a durable slot "
                        "regression")
                regressions.append(row)
            previous[key] = row
        if not regressions:
            return ()
        with self._connection:
            for row in regressions:
                self._connection.execute("""
                    UPDATE wallet_rpc_obligation_v1
                       SET state='BLOCKED',attempt_count=attempt_count+1,
                           next_attempt_at_utc=NULL,
                           last_error_code='LINEAGE_DURABLE_SLOT_REGRESSION',
                           completion_code=NULL,completed_at_utc=NULL
                     WHERE generation_id=?
                       AND state IN ('PENDING','RETRY_WAIT')
                """, (row["generation_id"],))
                self._connection.execute("""
                    UPDATE wallet_rpc_generation_v1 SET state='BLOCKED'
                     WHERE generation_id=? AND state IN ('SEALED','DRAINING')
                """, (row["generation_id"],))
                self._connection.execute("""
                    UPDATE wallet_rpc_discovery_stream_v1
                       SET state='BLOCKED',updated_at_utc=?
                     WHERE stream_id=?
                """, (now, row["stream_id"]))
        return tuple(row["generation_id"] for row in regressions)

    def list_hydration_obligations(self):
        """Load scheduler state in one query, including non-eligible blockers.

        DONE rows are omitted.  The scheduler deliberately receives SCANNING
        and BLOCKED generation rows as chronology barriers, while admitting RPC
        only for SEALED/DRAINING generations.
        """
        return tuple(WalletRpcHydrationObligationV1(*row) for row in
                     self._connection.execute("""
            SELECT obligation.obligation_id,obligation.generation_id,
                   generation.generation_number,generation.state,
                   obligation.stream_id,stream.purpose,
                   obligation.chain,obligation.commitment,
                   obligation.signature,signature.slot,
                   signature.transaction_index,obligation.wallet_address,
                   obligation.kind,obligation.scope_key,obligation.lane,
                   obligation.history_position,obligation.state,
                   obligation.attempt_count,obligation.next_attempt_at_utc,
                   obligation.discovered_at_utc,
                   signature.last_hydrated_at_utc,
                   signature.rpc_attempt_count,signature.next_attempt_at_utc
              FROM wallet_rpc_obligation_v1 obligation
              JOIN wallet_rpc_generation_v1 generation
                ON generation.generation_id=obligation.generation_id
              JOIN wallet_rpc_discovery_stream_v1 stream
                ON stream.stream_id=obligation.stream_id
              JOIN wallet_rpc_signature_v1 signature
                ON signature.chain=obligation.chain
               AND signature.commitment=obligation.commitment
               AND signature.signature=obligation.signature
             WHERE obligation.state<>'DONE'
             ORDER BY obligation.wallet_address,obligation.scope_key,
                      signature.slot,COALESCE(signature.transaction_index,-1),
                      generation.generation_number,
                      obligation.history_position DESC,obligation.kind,
                      obligation.obligation_id
        """))

    def release_hydration_retry(self, *, chain, commitment, signature,
                                now_utc):
        """Atomically make an eligible signature and its retry tasks pending."""
        now = _utc(now_utc)
        signature = solana_signature(signature)
        row = self._connection.execute("""
            SELECT next_attempt_at_utc FROM wallet_rpc_signature_v1
             WHERE chain=? AND commitment=? AND signature=?
        """, (chain, commitment, signature)).fetchone()
        if row is None:
            raise ValueError("unknown discovered signature")
        if row[0] is not None and row[0] > now:
            raise WalletRpcCatchupStateError(
                "signature retry is not yet eligible")
        with self._connection:
            self._connection.execute("""
                UPDATE wallet_rpc_signature_v1
                   SET next_attempt_at_utc=NULL
                 WHERE chain=? AND commitment=? AND signature=?
            """, (chain, commitment, signature))
            self._connection.execute("""
                UPDATE wallet_rpc_obligation_v1
                   SET state='PENDING',next_attempt_at_utc=NULL
                 WHERE chain=? AND commitment=? AND signature=?
                   AND state='RETRY_WAIT' AND next_attempt_at_utc<=?
            """, (chain, commitment, signature, now))

    def mark_hydration_retry(self, *, chain, commitment, signature,
                             obligation_ids, now_utc, next_attempt_at_utc,
                             error_code):
        """Persist one failed logical RPC and all tasks selected for it."""
        now = _utc(now_utc)
        retry_at = _utc(next_attempt_at_utc)
        error = _required_text(error_code, "error code")
        signature = solana_signature(signature)
        obligation_ids = tuple(obligation_ids)
        if not obligation_ids or len(obligation_ids) != len(set(obligation_ids)):
            raise ValueError("unique selected obligation ids required")
        with self._connection:
            cursor = self._connection.execute("""
                UPDATE wallet_rpc_signature_v1
                   SET last_rpc_attempt_at_utc=?,
                       rpc_attempt_count=rpc_attempt_count+1,
                       next_attempt_at_utc=?,last_error_code=?
                 WHERE chain=? AND commitment=? AND signature=?
            """, (now, retry_at, error, chain, commitment, signature))
            if cursor.rowcount != 1:
                raise ValueError("unknown discovered signature")
            updated = 0
            for chunk in bounded_chunks_v1(obligation_ids):
                updated += self._connection.execute(f"""
                    UPDATE wallet_rpc_obligation_v1
                       SET state='RETRY_WAIT',attempt_count=attempt_count+1,
                           next_attempt_at_utc=?,last_error_code=?,
                           completion_code=NULL,completed_at_utc=NULL
                     WHERE obligation_id IN ({placeholders_v1(len(chunk))})
                       AND chain=? AND commitment=? AND signature=?
                       AND state IN ('PENDING','RETRY_WAIT')
                """, (retry_at, error, *chunk,
                      chain, commitment, signature)).rowcount
            if updated != len(obligation_ids):
                raise WalletRpcCatchupStateError(
                    "selected hydration obligations changed before retry")

    def mark_hydration_blocked(self, *, chain, commitment, signature,
                               obligation_ids, now_utc, error_code):
        """Atomically block deterministic evidence contradictions."""
        now = _utc(now_utc)
        error = _required_text(error_code, "error code")
        signature = solana_signature(signature)
        obligation_ids = tuple(obligation_ids)
        if not obligation_ids or len(obligation_ids) != len(set(obligation_ids)):
            raise ValueError("unique selected obligation ids required")
        with self._connection:
            cursor = self._connection.execute("""
                UPDATE wallet_rpc_signature_v1
                   SET last_rpc_attempt_at_utc=?,
                       rpc_attempt_count=rpc_attempt_count+1,
                       next_attempt_at_utc=NULL,last_error_code=?
                 WHERE chain=? AND commitment=? AND signature=?
            """, (now, error, chain, commitment, signature))
            if cursor.rowcount != 1:
                raise ValueError("unknown discovered signature")
            updated = 0
            for chunk in bounded_chunks_v1(obligation_ids):
                updated += self._connection.execute(f"""
                    UPDATE wallet_rpc_obligation_v1
                       SET state='BLOCKED',attempt_count=attempt_count+1,
                           next_attempt_at_utc=NULL,last_error_code=?,
                           completion_code=NULL,completed_at_utc=NULL
                     WHERE obligation_id IN ({placeholders_v1(len(chunk))})
                       AND chain=? AND commitment=? AND signature=?
                       AND state IN ('PENDING','RETRY_WAIT')
                """, (error, *chunk, chain, commitment, signature)).rowcount
            if updated != len(obligation_ids):
                raise WalletRpcCatchupStateError(
                    "selected hydration obligations changed before block")
            # The two follow-up updates are idempotent state sets keyed by the
            # obligations, so applying them chunk by chunk is equivalent.
            for chunk in bounded_chunks_v1(obligation_ids):
                marks = placeholders_v1(len(chunk))
                self._connection.execute(f"""
                    UPDATE wallet_rpc_generation_v1 SET state='BLOCKED'
                     WHERE state IN ('SCANNING','SEALED','DRAINING')
                       AND generation_id IN (
                           SELECT generation_id FROM wallet_rpc_obligation_v1
                            WHERE obligation_id IN ({marks})
                       )
                """, chunk)
                self._connection.execute(f"""
                    UPDATE wallet_rpc_discovery_stream_v1
                       SET state='BLOCKED',updated_at_utc=?
                     WHERE stream_id IN (
                           SELECT stream_id FROM wallet_rpc_obligation_v1
                            WHERE obligation_id IN ({marks})
                       )
                """, (now, *chunk))

    def get_scheduler_state(self, scheduler_key):
        scheduler_key = _required_text(scheduler_key, "scheduler key")
        row = self._connection.execute("""
            SELECT scheduler_key,last_wallet_address,live_deficit,
                   backlog_deficit,scheduler_version,updated_at_utc,
                   last_stream_id
              FROM wallet_rpc_scheduler_state_v1 WHERE scheduler_key=?
        """, (scheduler_key,)).fetchone()
        return None if row is None else WalletRpcSchedulerStateV1(*row)

    def save_scheduler_state(self, *, scheduler_key, last_wallet_address,
                             live_deficit, backlog_deficit,
                             scheduler_version, now_utc,
                             last_stream_id=None):
        """Persist scheduler rotation before an admitted RPC can block/crash."""
        scheduler_key = _required_text(scheduler_key, "scheduler key")
        scheduler_version = _required_text(
            scheduler_version, "scheduler version")
        now = _utc(now_utc)
        if last_wallet_address is not None:
            last_wallet_address = solana_address(
                last_wallet_address, "last wallet address")
        if last_stream_id is not None:
            last_stream_id = _required_text(last_stream_id, "last stream ID")
        for value, name in ((live_deficit, "live deficit"),
                            (backlog_deficit, "backlog deficit")):
            if type(value) is not int or value < 0:
                raise ValueError(f"{name} must be a nonnegative integer")
        with self._connection:
            cursor = self._connection.execute("""
                INSERT INTO wallet_rpc_scheduler_state_v1(
                    scheduler_key,last_wallet_address,last_stream_id,live_deficit,
                    backlog_deficit,scheduler_version,updated_at_utc,
                    schema_version)
                VALUES(?,?,?,?,?,?,?,?)
                ON CONFLICT(scheduler_key) DO UPDATE SET
                    last_wallet_address=excluded.last_wallet_address,
                    last_stream_id=excluded.last_stream_id,
                    live_deficit=excluded.live_deficit,
                    backlog_deficit=excluded.backlog_deficit,
                    updated_at_utc=excluded.updated_at_utc
                WHERE wallet_rpc_scheduler_state_v1.scheduler_version=
                      excluded.scheduler_version
            """, (scheduler_key, last_wallet_address, last_stream_id, live_deficit,
                   backlog_deficit, scheduler_version, now, SCHEMA_VERSION))
            if cursor.rowcount != 1:
                raise WalletRpcCatchupStateError(
                    "scheduler version contradicts durable rotation state")
        return WalletRpcSchedulerStateV1(
            scheduler_key, last_wallet_address, live_deficit,
            backlog_deficit, scheduler_version, now, last_stream_id)

    @staticmethod
    def _admission_scheduler_key(wallet_address):
        wallet = solana_address(wallet_address, "wallet address")
        return f"{ADMISSION_SCHEDULER_PREFIX}{wallet}"

    def wallet_admission_metrics(self, wallet_address, *, now_utc):
        """Return non-overlapping durable work pressure for one wallet."""
        wallet = solana_address(wallet_address, "wallet address")
        now = datetime.fromisoformat(_utc(now_utc).replace("Z", "+00:00"))
        row = self._connection.execute("""
            SELECT COUNT(*) AS admitted_total,
                   COALESCE(SUM(obligation.state='DONE'),0) AS completed_total,
                   COALESCE(SUM(obligation.state<>'DONE'),0) AS admitted_pending,
                   COALESCE(SUM(
                       obligation.state<>'DONE' AND
                       signature.last_hydrated_at_utc IS NULL),0)
                       AS hydration_pending,
                   COALESCE(SUM(
                       obligation.state<>'DONE' AND
                       signature.last_hydrated_at_utc IS NOT NULL),0)
                       AS processing_pending,
                   COALESCE(SUM(obligation.state='RETRY_WAIT'),0)
                       AS retry_wait,
                   COALESCE(SUM(obligation.state='BLOCKED'),0) AS blocked,
                   COUNT(DISTINCT CASE WHEN obligation.state<>'DONE'
                                      THEN obligation.signature END)
                       AS signatures_pending,
                   MIN(CASE WHEN obligation.state<>'DONE'
                            THEN obligation.discovered_at_utc END)
                       AS oldest_pending_at_utc
              FROM wallet_rpc_obligation_v1 obligation
              JOIN wallet_rpc_signature_v1 signature
                ON signature.chain=obligation.chain
               AND signature.commitment=obligation.commitment
               AND signature.signature=obligation.signature
             WHERE obligation.wallet_address=?
        """, (wallet,)).fetchone()
        oldest = row["oldest_pending_at_utc"]
        age = 0 if oldest is None else max(0, int((
            now - datetime.fromisoformat(
                oldest.replace("Z", "+00:00"))).total_seconds()))
        return {
            "admitted_pending": int(row["admitted_pending"]),
            "hydration_pending": int(row["hydration_pending"]),
            "processing_pending": int(row["processing_pending"]),
            "retry_wait": int(row["retry_wait"]),
            "blocked": int(row["blocked"]),
            "signatures_pending": int(row["signatures_pending"]),
            "oldest_pending_age_seconds": age,
            "admitted_total": int(row["admitted_total"]),
            "completed_total": int(row["completed_total"]),
        }

    def get_admission_state(self, wallet_address):
        wallet = solana_address(wallet_address, "wallet address")
        row = self.get_scheduler_state(
            self._admission_scheduler_key(wallet))
        if row is None:
            return None
        if (row.scheduler_version != ADMISSION_STATE_VERSION or
                row.last_wallet_address != wallet or
                row.last_stream_id is None):
            raise WalletRpcCatchupStateError(
                "durable wallet RPC admission state is incompatible")
        try:
            value = json.loads(row.last_stream_id)
        except (TypeError, ValueError):
            raise WalletRpcCatchupStateError(
                "durable wallet RPC admission state is invalid") from None
        expected = {field.name for field in
                    WalletRpcAdmissionStateV1.__dataclass_fields__.values()}
        if not isinstance(value, dict) or set(value) != expected:
            raise WalletRpcCatchupStateError(
                "durable wallet RPC admission fields are invalid")
        state = WalletRpcAdmissionStateV1(**value)
        if (state.wallet_address != wallet or
                row.live_deficit != state.pause_count or
                row.backlog_deficit != state.throttle_count or
                row.updated_at_utc != state.observed_at_utc):
            raise WalletRpcCatchupStateError(
                "durable wallet RPC admission state contradicts scheduler")
        return state

    def save_admission_state(self, state):
        if not isinstance(state, WalletRpcAdmissionStateV1):
            raise ValueError("validated wallet RPC admission state required")
        payload = json.dumps(
            state.to_dict(), ensure_ascii=False, separators=(",", ":"),
            sort_keys=True)
        self.save_scheduler_state(
            scheduler_key=self._admission_scheduler_key(
                state.wallet_address),
            last_wallet_address=state.wallet_address,
            last_stream_id=payload,
            live_deficit=state.pause_count,
            backlog_deficit=state.throttle_count,
            scheduler_version=ADMISSION_STATE_VERSION,
            now_utc=state.observed_at_utc)
        return self.get_admission_state(state.wallet_address)

    def list_admission_states(self, wallets=None):
        if wallets is None:
            rows = self._connection.execute("""
                SELECT last_wallet_address
                  FROM wallet_rpc_scheduler_state_v1
                 WHERE scheduler_key LIKE ?
                 ORDER BY last_wallet_address
            """, (f"{ADMISSION_SCHEDULER_PREFIX}%",)).fetchall()
            wallets = tuple(row[0] for row in rows)
        else:
            wallets = tuple(sorted({
                solana_address(item, "wallet address") for item in wallets}))
        return tuple(
            state for wallet in wallets
            if (state := self.get_admission_state(wallet)) is not None)

    def mark_signature_hydrated(self, *, chain, commitment, signature, now_utc):
        """Record successful hydration metadata; obligations remain pending."""
        now = _utc(now_utc)
        signature = solana_signature(signature)
        with self._connection:
            cursor = self._connection.execute("""
                UPDATE wallet_rpc_signature_v1
                   SET last_rpc_attempt_at_utc=?,last_hydrated_at_utc=?,
                       rpc_attempt_count=rpc_attempt_count+1,
                       next_attempt_at_utc=NULL,last_error_code=NULL
                 WHERE chain=? AND commitment=? AND signature=?
            """, (now, now, chain, commitment, signature))
            if cursor.rowcount != 1:
                raise ValueError("unknown discovered signature")

    def mark_signature_retry(self, *, chain, commitment, signature, now_utc,
                             next_attempt_at_utc, error_code):
        now = _utc(now_utc)
        retry_at = _utc(next_attempt_at_utc)
        error = _required_text(error_code, "error code")
        signature = solana_signature(signature)
        with self._connection:
            cursor = self._connection.execute("""
                UPDATE wallet_rpc_signature_v1
                   SET last_rpc_attempt_at_utc=?,rpc_attempt_count=rpc_attempt_count+1,
                       next_attempt_at_utc=?,last_error_code=?
                 WHERE chain=? AND commitment=? AND signature=?
            """, (now, retry_at, error, chain, commitment, signature))
            if cursor.rowcount != 1:
                raise ValueError("unknown discovered signature")

    def required_functional_receipts(
            self, *, obligation_id=None, generation_id=None, stream_id=None):
        clauses = []
        parameters = []
        if obligation_id is not None:
            clauses.append("receipt.obligation_id=?")
            parameters.append(_required_text(obligation_id, "obligation ID"))
        if generation_id is not None:
            clauses.append("obligation.generation_id=?")
            parameters.append(_required_text(generation_id, "generation ID"))
        if stream_id is not None:
            clauses.append("obligation.stream_id=?")
            parameters.append(_required_text(stream_id, "stream ID"))
        sql = """
            SELECT receipt.obligation_id,receipt.functional_role,
                   receipt.database_instance_id,receipt.receipt_sequence,
                   receipt.receipt_hash,receipt.effect_kind,
                   receipt.source_chain,receipt.source_signature,
                   receipt.source_wallets_json,receipt.source_scope_key
              FROM wallet_rpc_obligation_required_receipt_v1 receipt
              JOIN wallet_rpc_obligation_v1 obligation
                ON obligation.obligation_id=receipt.obligation_id
        """
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY receipt.obligation_id,receipt.functional_role,receipt.receipt_sequence"
        return tuple(
            WalletRpcRequiredFunctionalReceiptV1(*row)
            for row in self._connection.execute(sql, parameters))

    def matching_functional_receipts_for_obligation(
            self, functional_stores, *, obligation_id):
        """Find durable effects whose provenance belongs to one obligation.

        This is a read-only restart bridge.  It deliberately applies the same
        strict role, effect-kind, chain, signature, wallet, and scope binding
        used when required receipts are persisted.
        """
        if not isinstance(functional_stores, dict):
            raise ValueError("functional store role mapping required")
        obligation = self.get_obligation(obligation_id)
        if obligation is None:
            raise ValueError("unknown obligation")
        matching = {}
        for functional_role, functional_store in sorted(
                functional_stores.items()):
            identity = getattr(functional_store, "database_identity", None)
            if (identity is None or identity.role != functional_role):
                raise WalletRpcCatchupStateError(
                    "FUNCTIONAL_HISTORY_ROLLBACK_OR_DIVERGENCE: functional "
                    "store role mapping is invalid")
            lookup = getattr(
                functional_store,
                "functional_effect_receipts_for_source", None)
            if lookup is None:
                raise WalletRpcCatchupStateError(
                    "FUNCTIONAL_HISTORY_ROLLBACK_OR_DIVERGENCE: functional "
                    "store cannot recover durable receipts")
            for receipt in lookup(
                    source_chain=obligation.chain,
                    source_signature=obligation.signature):
                if _receipt_belongs_to_obligation(receipt, obligation):
                    matching[_receipt_binding_key(receipt)] = receipt
        return tuple(matching[key] for key in sorted(matching))

    def validate_required_functional_receipts(
            self, functional_stores, *, generation_id=None, stream_id=None):
        if not isinstance(functional_stores, dict):
            raise ValueError("functional store role mapping required")
        receipts = self.required_functional_receipts(
            generation_id=generation_id, stream_id=stream_id)
        for receipt in receipts:
            obligation = self.get_obligation(receipt.obligation_id)
            if (obligation is None or
                    not _receipt_belongs_to_obligation(receipt, obligation)):
                raise WalletRpcCatchupStateError(
                    "FUNCTIONAL_RECEIPT_PROVENANCE_CONTRADICTION: required "
                    "functional receipt contradicts its obligation")
            functional_store = functional_stores.get(receipt.functional_role)
            if functional_store is None:
                raise WalletRpcCatchupStateError(
                    "FUNCTIONAL_HISTORY_ROLLBACK_OR_DIVERGENCE: missing "
                    f"functional store {receipt.functional_role}")
            identity = getattr(functional_store, "database_identity", None)
            if (identity is None or identity.role != receipt.functional_role or
                    identity.database_instance_id !=
                    receipt.database_instance_id):
                raise WalletRpcCatchupStateError(
                    "FUNCTIONAL_HISTORY_ROLLBACK_OR_DIVERGENCE: functional "
                    "database identity mismatch")
            try:
                actual = functional_store.validate_functional_effect_receipt(
                    receipt_sequence=receipt.receipt_sequence,
                    receipt_hash=receipt.receipt_hash)
            except (AttributeError, ValueError) as error:
                raise WalletRpcCatchupStateError(
                    "FUNCTIONAL_HISTORY_ROLLBACK_OR_DIVERGENCE: required "
                    "functional receipt is absent or divergent") from error
            if (not isinstance(actual, FunctionalEffectReceiptV1) or
                    actual.effect_kind != receipt.effect_kind or
                    actual.provenance != receipt.provenance or
                    not _receipt_belongs_to_obligation(actual, obligation)):
                raise WalletRpcCatchupStateError(
                    "FUNCTIONAL_RECEIPT_PROVENANCE_CONTRADICTION: functional "
                    "receipt provenance is absent or divergent")
        return receipts

    def mark_obligation_done(
            self, obligation_id, *, now_utc, completion_code,
            required_receipts=()):
        now = _utc(now_utc)
        completion = _required_text(completion_code, "completion code")
        required_receipts = tuple(required_receipts)
        if any(not isinstance(item, FunctionalEffectReceiptV1)
               for item in required_receipts):
            raise ValueError("validated functional effect receipts required")
        obligation = self.get_obligation(obligation_id)
        if obligation is None:
            raise ValueError("unknown obligation")
        if completion not in COMPLETION_CODES_BY_KIND[obligation.kind]:
            raise WalletRpcCatchupStateError(
                "completion code is invalid for obligation kind")
        if any(not _receipt_belongs_to_obligation(item, obligation)
               for item in required_receipts):
            raise WalletRpcCatchupStateError(
                "FUNCTIONAL_RECEIPT_PROVENANCE_CONTRADICTION: functional "
                "receipt does not belong to obligation evidence")
        receipt_keys = tuple(sorted({
            _receipt_binding_key(item) for item in required_receipts}))
        if len(receipt_keys) != len(required_receipts):
            raise ValueError("duplicate functional effect receipt")
        if obligation.state == "DONE":
            if obligation.completion_code != completion:
                raise WalletRpcCatchupStateError(
                    "completed obligation has a different completion code")
            existing = tuple(sorted(
                _receipt_binding_key(receipt)
                for receipt in self.required_functional_receipts(
                    obligation_id=obligation_id)))
            if existing != receipt_keys:
                raise WalletRpcCatchupStateError(
                    "completed obligation has different functional receipts")
            return
        if obligation.state == "BLOCKED":
            raise WalletRpcCatchupStateError("blocked obligation cannot complete")
        requires_effects = bool(self._connection.execute("""
            SELECT requires_effects FROM wallet_rpc_completion_code_v1
             WHERE kind=? AND completion_code=?
        """, (obligation.kind, completion)).fetchone()[0])
        primary_effect = _PRIMARY_EFFECT_BY_OBLIGATION.get(obligation.kind)
        if (requires_effects and
                not any((_receipt_role(item), item.effect_kind) == primary_effect
                        for item in required_receipts)):
            raise WalletRpcCatchupStateError(
                "effect completion requires its canonical functional receipt")
        with self._connection:
            for receipt in required_receipts:
                self._connection.execute("""
                    INSERT INTO wallet_rpc_obligation_required_receipt_v1(
                        obligation_id,functional_role,database_instance_id,
                        receipt_sequence,receipt_hash,effect_kind,source_chain,
                        source_signature,source_wallets_json,source_scope_key,
                        schema_version)
                    VALUES(?,?,?,?,?,?,?,?,?,?,?)
                """, (
                    obligation_id, receipt.role,
                    receipt.database_instance_id, receipt.receipt_sequence,
                    receipt.receipt_hash, receipt.effect_kind,
                    receipt.provenance.source_chain,
                    receipt.provenance.source_signature,
                    _canonical_wallets_json(receipt.provenance.source_wallets),
                    receipt.provenance.source_scope_key, SCHEMA_VERSION,
                ))
            self._connection.execute("""
                UPDATE wallet_rpc_obligation_v1
                   SET state='DONE',attempt_count=attempt_count+1,
                       next_attempt_at_utc=NULL,last_error_code=NULL,
                       completion_code=?,completed_at_utc=?
                 WHERE obligation_id=?
            """, (completion, now, obligation_id))

    def mark_obligation_retry(self, obligation_id, *, now_utc,
                              next_attempt_at_utc, error_code):
        now = _utc(now_utc)
        retry_at = _utc(next_attempt_at_utc)
        error = _required_text(error_code, "error code")
        with self._connection:
            cursor = self._connection.execute("""
                UPDATE wallet_rpc_obligation_v1
                   SET state='RETRY_WAIT',attempt_count=attempt_count+1,
                       next_attempt_at_utc=?,last_error_code=?,
                       completion_code=NULL,completed_at_utc=NULL
                 WHERE obligation_id=? AND state IN ('PENDING','RETRY_WAIT')
            """, (retry_at, error, obligation_id))
            if cursor.rowcount != 1:
                raise WalletRpcCatchupStateError(
                    "only pending obligations can enter retry wait")
        # `now` is validated for a common call contract even though retry state
        # keeps only the actionable next timestamp.
        del now

    def release_obligation_retry(self, obligation_id, *, now_utc):
        now = _utc(now_utc)
        with self._connection:
            cursor = self._connection.execute("""
                UPDATE wallet_rpc_obligation_v1
                   SET state='PENDING',next_attempt_at_utc=NULL
                 WHERE obligation_id=? AND state='RETRY_WAIT'
                   AND next_attempt_at_utc<=?
            """, (obligation_id, now))
            if cursor.rowcount != 1:
                raise WalletRpcCatchupStateError(
                    "obligation retry is not yet eligible")

    def mark_obligation_blocked(self, obligation_id, *, now_utc, error_code):
        now = _utc(now_utc)
        error = _required_text(error_code, "error code")
        row = self._connection.execute("""
            SELECT generation_id,stream_id,state FROM wallet_rpc_obligation_v1
             WHERE obligation_id=?
        """, (obligation_id,)).fetchone()
        if row is None:
            raise ValueError("unknown obligation")
        if row["state"] == "DONE":
            raise WalletRpcCatchupStateError("completed obligation cannot be blocked")
        with self._connection:
            self._connection.execute("""
                UPDATE wallet_rpc_obligation_v1
                   SET state='BLOCKED',attempt_count=attempt_count+1,
                       next_attempt_at_utc=NULL,last_error_code=?,
                       completion_code=NULL,completed_at_utc=NULL
                 WHERE obligation_id=?
            """, (error, obligation_id))
            self._connection.execute("""
                UPDATE wallet_rpc_generation_v1 SET state='BLOCKED'
                 WHERE generation_id=? AND state<>'BLOCKED'
            """, (row["generation_id"],))
            self._connection.execute("""
                UPDATE wallet_rpc_discovery_stream_v1
                   SET state='BLOCKED',updated_at_utc=? WHERE stream_id=?
            """, (now, row["stream_id"]))

    def generation_readiness(
            self, generation_id, *, authority_policy="AUTHORITATIVE"):
        _choice(authority_policy, AUTHORITY_POLICIES, "authority policy")
        generation = self.get_generation(generation_id)
        if generation is None:
            raise ValueError("unknown generation")
        pending = self._connection.execute("""
            SELECT 1 FROM wallet_rpc_obligation_v1
             WHERE generation_id=? AND state<>'DONE' LIMIT 1
        """, (generation_id,)).fetchone()
        prior = self._connection.execute("""
            SELECT 1 FROM wallet_rpc_generation_v1
             WHERE stream_id=? AND generation_number<? AND state<>'COMMITTED'
             LIMIT 1
        """, (generation.stream_id, generation.generation_number)).fetchone()
        state_ready = generation.state in {"SEALED", "DRAINING"}
        functional_complete = state_ready and pending is None
        predecessors_committed = prior is None
        boundary_verified = (
            generation.boundary_proof_confidence == "VERIFIED")
        base_complete = functional_complete and predecessors_committed
        policy_complete = base_complete and (
            authority_policy == "SHADOW" or boundary_verified)
        authority_eligible = base_complete and boundary_verified
        return WalletRpcGenerationReadinessV1(
            generation_id, authority_policy, functional_complete,
            predecessors_committed, boundary_verified, policy_complete,
            authority_eligible, authority_eligible)

    def generation_functionally_complete(self, generation_id):
        return self.generation_readiness(
            generation_id, authority_policy="SHADOW").functional_complete

    def generation_can_advance(self, generation_id):
        return self.generation_readiness(
            generation_id, authority_policy="AUTHORITATIVE").committable

    def processed_watermark_is_authoritative(self, stream_id):
        """Return whether the current stream high may leave the V6 DB.

        A generation-zero cursor imported from legacy is historical authority.
        A FROM_NOW provider observation is only a local scan baseline.  Every
        later V6 advance must be backed by a committed VERIFIED generation.
        """
        stream = self.get_stream(stream_id)
        if stream is None:
            raise ValueError("unknown discovery stream")
        if stream.processed_high_signature is None:
            return False
        committed = self._connection.execute("""
            SELECT boundary_proof_confidence
              FROM wallet_rpc_generation_v1
             WHERE stream_id=? AND state='COMMITTED'
               AND high_signature=? AND high_slot=?
             ORDER BY generation_number DESC LIMIT 1
        """, (stream_id, stream.processed_high_signature,
              stream.processed_high_slot)).fetchone()
        if committed is not None:
            return committed[0] == "VERIFIED"
        return stream.activation_proof_kind is None

    def mark_generation_draining(self, generation_id):
        generation = self.get_generation(generation_id)
        if generation is None or generation.state not in {"SEALED", "DRAINING"}:
            raise WalletRpcCatchupStateError("generation is not sealed")
        if generation.state == "SEALED":
            with self._connection:
                self._connection.execute(
                    "UPDATE wallet_rpc_generation_v1 SET state='DRAINING' WHERE generation_id=?",
                    (generation_id,))
                self._connection.execute("""
                    UPDATE wallet_rpc_discovery_stream_v1 SET state='DRAINING'
                     WHERE stream_id=? AND state='SEALED'
                """, (generation.stream_id,))
        return self.get_generation(generation_id)

    def require_maintenance_authority(self, authority):
        """Require the live writer barrier for authority-changing writes."""
        binding = self.activation_binding()
        expected_domain = None if binding is None else binding.campaign_id
        return require_campaign_maintenance_authority(
            authority, domain_identity=expected_domain)

    def commit_generation(
            self, generation_id, *, now_utc, maintenance_authority,
            functional_stores=None):
        """Atomically commit a complete generation and its processed watermark."""
        self.require_maintenance_authority(maintenance_authority)
        now = _utc(now_utc)
        generation = self.get_generation(generation_id)
        if generation is None:
            raise ValueError("unknown generation")
        if generation.state == "COMMITTED":
            return generation
        if not self.generation_can_advance(generation_id):
            raise WalletRpcCatchupStateError(
                "generation cannot advance with pending or prior work or "
                "without verified boundary authority")
        required_receipts = self.required_functional_receipts(
            generation_id=generation_id)
        if required_receipts and functional_stores is None:
            raise WalletRpcCatchupStateError(
                "FUNCTIONAL_HISTORY_ROLLBACK_OR_DIVERGENCE: generation "
                "commit requires all functional stores")
        if functional_stores is not None:
            self.validate_required_functional_receipts(
                functional_stores, generation_id=generation_id)
        with self._connection:
            self._connection.execute("""
                UPDATE wallet_rpc_generation_v1
                   SET state='COMMITTED',committed_at_utc=?
                 WHERE generation_id=?
            """, (now, generation_id))
            self._connection.execute("""
                UPDATE wallet_rpc_discovery_stream_v1
                   SET processed_high_signature=?,processed_high_slot=?,
                       state=CASE
                         WHEN EXISTS(
                           SELECT 1 FROM wallet_rpc_generation_v1 remaining
                            WHERE remaining.stream_id=? AND remaining.state='BLOCKED'
                         ) THEN 'BLOCKED'
                         WHEN EXISTS(
                           SELECT 1 FROM wallet_rpc_generation_v1 remaining
                            WHERE remaining.stream_id=? AND remaining.state='SCANNING'
                         ) THEN 'SCANNING'
                         WHEN EXISTS(
                           SELECT 1 FROM wallet_rpc_generation_v1 remaining
                            WHERE remaining.stream_id=? AND remaining.state='SEALED'
                         ) THEN 'SEALED'
                         WHEN EXISTS(
                           SELECT 1 FROM wallet_rpc_generation_v1 remaining
                            WHERE remaining.stream_id=? AND remaining.state='DRAINING'
                         ) THEN 'DRAINING'
                         ELSE 'IDLE' END,
                       updated_at_utc=? WHERE stream_id=?
            """, (generation.high_signature, generation.high_slot,
                  generation.stream_id, generation.stream_id,
                  generation.stream_id, generation.stream_id,
                  now, generation.stream_id))
        return self.get_generation(generation_id)

    def backlog_metrics(self, *, now_utc):
        now = datetime.fromisoformat(_utc(now_utc).replace("Z", "+00:00"))
        rows = self._connection.execute("""
            SELECT state,lane,wallet_address,discovered_at_utc
              FROM wallet_rpc_obligation_v1 WHERE state<>'DONE'
        """).fetchall()
        ages = [max(0, int((now - datetime.fromisoformat(
            row["discovered_at_utc"].replace("Z", "+00:00"))).total_seconds()))
                for row in rows]
        generations = {row[0]: row[1] for row in self._connection.execute("""
            SELECT state,COUNT(*) FROM wallet_rpc_generation_v1 GROUP BY state
        """)}
        return {
            "backlog_pending": sum(row["state"] in {"PENDING", "RETRY_WAIT"}
                                   for row in rows),
            "backlog_blocked": sum(row["state"] == "BLOCKED" for row in rows),
            "oldest_backlog_age_seconds": max(ages, default=0),
            "wallets_with_backlog": len({row["wallet_address"] for row in rows}),
            "live_pending": sum(
                row["lane"] == "LIVE" and row["state"] in {"PENDING", "RETRY_WAIT"}
                for row in rows),
            "backlog_lane_pending": sum(
                row["lane"] == "BACKLOG" and row["state"] in {"PENDING", "RETRY_WAIT"}
                for row in rows),
            "generations": generations,
            "schema_version": SCHEMA_VERSION,
        }

    def activation_binding(self):
        row = self._connection.execute("""
            SELECT activation_id,campaign_id,functional_set_id,
                   functional_roles_json,work_schema_version,binding_digest,
                   created_at_utc,binding_version
              FROM wallet_rpc_activation_binding_v1
             WHERE binding_key='activation'
        """).fetchone()
        return None if row is None else WalletRpcActivationBindingV1(*row)

    def bind_activation(self, binding):
        """Bind an empty queue once; an operational queue cannot be adopted."""
        if not isinstance(binding, WalletRpcActivationBindingV1):
            raise ValueError("validated wallet RPC activation binding required")
        if (binding.work_schema_version != self.schema_version or
                binding.binding_version != BINDING_VERSION):
            raise WalletRpcCatchupStateError(
                "wallet RPC activation binding uses an incompatible protocol")
        existing = self.activation_binding()
        if existing is not None:
            if existing != binding:
                raise WalletRpcCatchupStateError(
                    "wallet RPC work DB belongs to another activation")
            return existing
        try:
            self._connection.execute("BEGIN IMMEDIATE")
            existing = self.activation_binding()
            if existing is not None:
                if existing != binding:
                    raise WalletRpcCatchupStateError(
                        "wallet RPC work DB belongs to another activation")
            elif self._operational_state_present():
                raise WalletRpcCatchupStateError(
                    "unbound wallet RPC work DB already contains operational "
                    "state")
            else:
                self._connection.execute("""
                    INSERT INTO wallet_rpc_activation_binding_v1(
                        binding_key,activation_id,campaign_id,
                        functional_set_id,functional_roles_json,
                        work_schema_version,binding_digest,created_at_utc,
                        binding_version)
                    VALUES('activation',?,?,?,?,?,?,?,?)
                """, (
                    binding.activation_id, binding.campaign_id,
                    binding.functional_set_id,
                    binding.functional_roles_json,
                    binding.work_schema_version, binding.binding_digest,
                    binding.created_at_utc, binding.binding_version,
                ))
            self._connection.commit()
        except Exception:
            self._connection.rollback()
            raise
        return self.activation_binding()

    def validate_activation_binding(self, expected):
        if not isinstance(expected, WalletRpcActivationBindingV1):
            raise ValueError("validated wallet RPC activation binding required")
        actual = self.activation_binding()
        if actual != expected:
            raise WalletRpcCatchupStateError(
                "wallet RPC work DB activation binding mismatch")
        return actual

    def _operational_state_present(self):
        for table in (
                "wallet_rpc_discovery_stream_v1",
                "wallet_rpc_generation_v1",
                "wallet_rpc_signature_v1",
                "wallet_rpc_discovery_page_v1",
                "wallet_rpc_obligation_v1",
                "wallet_rpc_scheduler_state_v1"):
            if self._connection.execute(
                    f"SELECT 1 FROM {table} LIMIT 1").fetchone() is not None:
                return True
        return False

    def has_operational_state(self):
        """Return whether queue scheduling/discovery state exists."""
        return self._operational_state_present()

    def has_durable_state(self):
        """Return whether binding or operational queue state exists."""
        return (self.activation_binding() is not None or
                self._operational_state_present())

    def table_names(self):
        return frozenset(row[0] for row in self._connection.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"))

    def close(self):
        self._connection.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
