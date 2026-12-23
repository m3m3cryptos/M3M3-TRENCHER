"""Portable, deterministic and network-free Wallet RPC replay inputs.

The bundle contains provider history and, when available, normalized standard
Solana transaction evidence.  A missing transaction is explicit evidence
about the source dataset, not a reason to synthesize a response.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass, replace
import hashlib
import json
from pathlib import Path
import re

from m3m3.events.live_downstream_lineage_v1 import (
    LiveLineageWalletWatchV1, LiveTokenLineageWatchV1,
)
from m3m3.events.canonical_trade_v1 import CanonicalWalletTradeV1
from m3m3.events.solana_transaction_v1 import (
    CHAIN, SolanaAccountKeyV1, SolanaInstructionV1,
    SolanaLamportDeltaV1, SolanaLogMessageV1,
    SolanaTokenBalanceV1, SolanaTokenDeltaV1,
    SolanaTransactionEvidenceV1, solana_address, solana_signature,
)
from m3m3.events.wallet_v1 import utc_timestamp
from m3m3.ingestion.evm.wallet_v1 import canonical_json
from m3m3.ingestion.solana.wallet_activity_v1 import (
    SolanaActivityRpcError, SolanaSignatureInfoV1,
)


REPLAY_BUNDLE_SCHEMA_V1 = "m3m3-wallet-rpc-replay/v1"
REPLAY_BUNDLE_SCHEMA = "m3m3-wallet-rpc-replay/v2"
REPLAY_CHRONOLOGY_SCHEMA = "m3m3-wallet-rpc-replay-chronology/v1"
HYDRATION_ERRORS = frozenset({
    "MALFORMED", "RPC_429", "TIMEOUT", "TRANSPORT", "UNAVAILABLE",
})
DISCOVERY_ERRORS = frozenset({"RPC_429", "TIMEOUT", "TRANSPORT"})
_SHA256 = re.compile(r"[0-9a-f]{64}")


def _exact_fields(value, expected, name):
    if not isinstance(value, dict) or set(value) != set(expected):
        raise ValueError(f"{name} fields contradict replay schema")
    return value


def _optional_uint(value, name):
    if value is not None and (type(value) is not int or value < 0):
        raise ValueError(f"{name} must be a nonnegative integer or null")
    return value


def _json_value(value, name):
    try:
        encoded = canonical_json(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{name} must be canonical JSON") from exc
    if b"NaN" in encoded or b"Infinity" in encoded:
        raise ValueError(f"{name} cannot contain non-finite numbers")
    return value


def transaction_evidence_from_dict(value):
    """Rebuild canonical evidence without accepting unvalidated raw objects."""
    if not isinstance(value, dict):
        raise ValueError("transaction evidence must be an object")
    fields = dict(value)
    supplied_id = fields.pop("evidence_id", None)
    expected = set(SolanaTransactionEvidenceV1.__dataclass_fields__)
    if set(fields) != expected:
        raise ValueError("transaction evidence fields contradict schema")
    converters = {
        "ordered_account_keys": SolanaAccountKeyV1,
        "lamport_deltas": SolanaLamportDeltaV1,
        "pre_token_balances": SolanaTokenBalanceV1,
        "post_token_balances": SolanaTokenBalanceV1,
        "token_deltas": SolanaTokenDeltaV1,
        "log_messages": SolanaLogMessageV1,
    }
    for name, expected_type in converters.items():
        rows = fields.get(name)
        if not isinstance(rows, list):
            raise ValueError(f"transaction evidence {name} must be an array")
        fields[name] = tuple(expected_type(**row) for row in rows)
    for name in ("outer_instructions", "inner_instructions"):
        rows = fields.get(name)
        if not isinstance(rows, list):
            raise ValueError(f"transaction evidence {name} must be an array")
        converted = []
        for row in rows:
            values = dict(row)
            accounts = values.get("accounts")
            if not isinstance(accounts, list):
                raise ValueError("instruction accounts must be an array")
            values["accounts"] = tuple(accounts)
            converted.append(SolanaInstructionV1(**values))
        fields[name] = tuple(converted)
    for name in (
            "signer_addresses", "writable_addresses",
            "pre_balances_lamports", "post_balances_lamports"):
        values = fields.get(name)
        if not isinstance(values, list):
            raise ValueError(f"transaction evidence {name} must be an array")
        fields[name] = tuple(values)
    result = SolanaTransactionEvidenceV1(**fields)
    if supplied_id is not None and supplied_id != result.evidence_id:
        raise ValueError("transaction evidence ID mismatch")
    return result


@dataclass(frozen=True)
class ReplayBoundaryV1:
    signature: str
    slot: int
    block_time: int | None
    transaction_index: int | None
    proof_kind: str
    confidence: str

    def __post_init__(self):
        solana_signature(self.signature)
        _optional_uint(self.slot, "boundary slot")
        _optional_uint(self.block_time, "boundary block time")
        _optional_uint(self.transaction_index, "boundary transaction index")
        if self.confidence != "VERIFIED":
            raise ValueError("replay boundary must be VERIFIED")
        if self.proof_kind != "EXPLICIT_SIGNATURE_BOUNDARY":
            raise ValueError("unsupported replay boundary proof")

    @classmethod
    def from_dict(cls, value):
        return cls(**_exact_fields(value, (
            "signature", "slot", "block_time", "transaction_index",
            "proof_kind", "confidence"), "replay boundary"))


@dataclass(frozen=True)
class ReplaySignatureV1:
    signature: str
    history_position: int
    slot: int
    block_time: int | None
    transaction_index: int | None
    error: object | None
    memo: str | None
    confirmation_status: str | None
    evidence: SolanaTransactionEvidenceV1 | None
    hydration_error: str | None
    observed_at_utc: str | None = None

    def __post_init__(self):
        solana_signature(self.signature)
        if type(self.history_position) is not int or self.history_position < 0:
            raise ValueError("history position must be nonnegative")
        if type(self.slot) is not int or self.slot < 0:
            raise ValueError("signature slot must be nonnegative")
        _optional_uint(self.block_time, "signature block time")
        _optional_uint(self.transaction_index, "signature transaction index")
        _json_value(self.error, "signature error")
        if self.memo is not None and not isinstance(self.memo, str):
            raise ValueError("signature memo must be text or null")
        if self.confirmation_status not in {None, "confirmed", "finalized"}:
            raise ValueError("unsupported signature confirmation status")
        if self.hydration_error not in HYDRATION_ERRORS | {None}:
            raise ValueError("unsupported replay hydration error")
        if self.observed_at_utc is not None:
            object.__setattr__(self, "observed_at_utc",
                               utc_timestamp(self.observed_at_utc))
        if self.evidence is not None:
            if (self.evidence.signature != self.signature or
                    self.evidence.slot != self.slot):
                raise ValueError("transaction evidence contradicts signature history")
            if self.hydration_error is not None:
                raise ValueError("available evidence cannot define a hydration error")

    def to_dict(self, *, include_observed_at=True):
        value = asdict(self)
        if not include_observed_at:
            value.pop("observed_at_utc")
        value["evidence"] = (
            None if self.evidence is None else self.evidence.to_dict())
        return value

    @classmethod
    def from_dict(cls, value, *, include_observed_at=True):
        expected = (
            "signature", "history_position", "slot", "block_time",
            "transaction_index", "error", "memo", "confirmation_status",
            "evidence", "hydration_error")
        if include_observed_at:
            expected += ("observed_at_utc",)
        fields = dict(_exact_fields(value, expected, "replay signature"))
        fields.setdefault("observed_at_utc", None)
        if fields["evidence"] is not None:
            fields["evidence"] = transaction_evidence_from_dict(
                fields["evidence"])
        return cls(**fields)


@dataclass(frozen=True)
class ReplayWalletHistoryV1:
    wallet_address: str
    boundary: ReplayBoundaryV1 | None
    signatures: tuple[ReplaySignatureV1, ...]
    discovery_error: str | None = None

    def __post_init__(self):
        solana_address(self.wallet_address, "replay wallet")
        if self.boundary is not None and not isinstance(
                self.boundary, ReplayBoundaryV1):
            raise ValueError("validated replay boundary required")
        if type(self.signatures) is not tuple or any(
                not isinstance(item, ReplaySignatureV1)
                for item in self.signatures):
            raise ValueError("validated replay signatures required")
        if self.discovery_error not in DISCOVERY_ERRORS | {None}:
            raise ValueError("unsupported replay discovery error")
        if tuple(item.history_position for item in self.signatures) != tuple(
                range(len(self.signatures))):
            raise ValueError("history positions must be contiguous newest-first")
        values = [item.signature for item in self.signatures]
        if len(values) != len(set(values)):
            raise ValueError("duplicate signature in replay wallet history")
        if any(self.signatures[index].slot < self.signatures[index + 1].slot
               for index in range(len(self.signatures) - 1)):
            raise ValueError("replay history must be newest-to-oldest")
        if (self.boundary is not None and self.signatures and
                self.boundary.slot > self.signatures[-1].slot):
            raise ValueError("replay boundary cannot be newer than history")
        if (self.boundary is not None and
                self.boundary.signature in set(values)):
            raise ValueError("replay boundary must be exclusive")

    def to_dict(self, *, include_observed_at=True):
        return {
            "wallet_address": self.wallet_address,
            "boundary": (
                None if self.boundary is None else asdict(self.boundary)),
            "signatures": [item.to_dict(
                include_observed_at=include_observed_at)
                for item in self.signatures],
            "discovery_error": self.discovery_error,
        }

    @classmethod
    def from_dict(cls, value, *, include_observed_at=True):
        fields = _exact_fields(value, (
            "wallet_address", "boundary", "signatures", "discovery_error"),
            "replay wallet history")
        if not isinstance(fields["signatures"], list):
            raise ValueError("replay signatures must be an array")
        return cls(
            fields["wallet_address"],
            None if fields["boundary"] is None else
            ReplayBoundaryV1.from_dict(fields["boundary"]),
            tuple(ReplaySignatureV1.from_dict(
                item, include_observed_at=include_observed_at)
                  for item in fields["signatures"]),
            fields["discovery_error"],
        )


@dataclass(frozen=True)
class ReplayLineageScopeV1:
    lineage: LiveTokenLineageWatchV1
    members: tuple[LiveLineageWalletWatchV1, ...]
    root_trade: CanonicalWalletTradeV1

    def __post_init__(self):
        if not isinstance(self.lineage, LiveTokenLineageWatchV1):
            raise ValueError("validated replay lineage required")
        if not isinstance(self.root_trade, CanonicalWalletTradeV1):
            raise ValueError("validated replay lineage root trade required")
        if (self.root_trade.event_id != self.lineage.root_buy_event_id or
                self.root_trade.chain != self.lineage.chain or
                self.root_trade.wallet_address != self.lineage.root_wallet or
                self.root_trade.trade_type != "BUY" or
                self.root_trade.target.asset != self.lineage.asset):
            raise ValueError("replay lineage root trade contradicts scope")
        if type(self.members) is not tuple or not self.members or any(
                not isinstance(item, LiveLineageWalletWatchV1)
                for item in self.members):
            raise ValueError("replay lineage requires validated members")
        if any(item.lineage_id != self.lineage.lineage_id
               for item in self.members):
            raise ValueError("replay lineage member scope mismatch")
        identities = [item.wallet_address for item in self.members]
        if identities != sorted(set(identities)):
            raise ValueError(
                "replay lineage members must be sorted and unique")
        if any(item.chain != self.lineage.chain or
               item.asset != self.lineage.asset for item in self.members):
            raise ValueError("replay lineage member contradicts scope")
        if not any(item.wallet_address == self.lineage.root_wallet and
                   item.hop_depth == 0 for item in self.members):
            raise ValueError("replay lineage root member is unavailable")

    def to_dict(self):
        return {
            "lineage": self.lineage.to_dict(),
            "members": [item.to_dict() for item in self.members],
            "root_trade": self.root_trade.to_dict(),
        }

    @classmethod
    def from_dict(cls, value):
        fields = _exact_fields(
            value, ("lineage", "members", "root_trade"),
            "replay lineage scope")
        if not isinstance(fields["members"], list):
            raise ValueError("replay lineage members must be an array")
        return cls(
            LiveTokenLineageWatchV1.from_dict(fields["lineage"]),
            tuple(LiveLineageWalletWatchV1.from_dict(item)
                  for item in fields["members"]),
            CanonicalWalletTradeV1.from_dict(fields["root_trade"]),
        )


@dataclass(frozen=True)
class ReplayQuotePolicyV1:
    spl_mints: tuple[str, ...]
    include_native: bool
    require_wallet_signer: bool

    def __post_init__(self):
        if (type(self.spl_mints) is not tuple or
                self.spl_mints != tuple(sorted(set(self.spl_mints)))):
            raise ValueError("quote SPL mints must be sorted and unique")
        for mint in self.spl_mints:
            solana_address(mint, "quote SPL mint")
        if type(self.include_native) is not bool:
            raise ValueError("include native quote must be boolean")
        if type(self.require_wallet_signer) is not bool:
            raise ValueError("wallet signer policy must be boolean")
        if not self.spl_mints and not self.include_native:
            raise ValueError("at least one replay quote asset is required")

    def to_dict(self):
        return {
            "spl_mints": list(self.spl_mints),
            "include_native": self.include_native,
            "require_wallet_signer": self.require_wallet_signer,
        }

    @classmethod
    def from_dict(cls, value):
        fields = _exact_fields(value, (
            "spl_mints", "include_native", "require_wallet_signer"),
            "replay quote policy")
        if not isinstance(fields["spl_mints"], list):
            raise ValueError("quote SPL mints must be an array")
        return cls(tuple(fields["spl_mints"]), fields["include_native"],
                   fields["require_wallet_signer"])


@dataclass(frozen=True)
class ReplaySourceV1:
    kind: str
    identifier: str
    sha256: str | None
    subset: str

    def __post_init__(self):
        for value, name in ((self.kind, "source kind"),
                            (self.identifier, "source identifier"),
                            (self.subset, "source subset")):
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{name} required")
        if self.sha256 is not None and not _SHA256.fullmatch(self.sha256):
            raise ValueError("source hash must be SHA-256 or null")

    @classmethod
    def from_dict(cls, value):
        return cls(**_exact_fields(
            value, ("kind", "identifier", "sha256", "subset"),
            "replay source"))


_CHRONOLOGY_TABLE_FIELDS = {
    "wallet_rpc_discovery_stream_v1": frozenset({
        "stream_id", "chain", "wallet_address", "commitment", "purpose",
        "scope_key", "state", "processed_high_signature",
        "processed_high_slot", "discovered_high_signature",
        "discovered_high_slot", "scan_before_signature",
        "scan_high_signature", "scan_high_slot", "boundary_signature",
        "boundary_slot", "boundary_time_utc", "activation_proof_kind",
        "activation_proof_confidence", "activation_fence_at_utc",
        "activation_observed_at_utc", "empty_head_observation_count",
        "generation_number", "updated_at_utc", "schema_version",
    }),
    "wallet_rpc_generation_v1": frozenset({
        "generation_id", "stream_id", "generation_number",
        "low_boundary_signature", "high_signature", "high_slot", "state",
        "discovered_count", "created_at_utc", "sealed_at_utc",
        "seal_reason", "boundary_proof_kind",
        "boundary_proof_confidence", "boundary_proof_page_id",
        "committed_at_utc", "schema_version",
    }),
    "wallet_rpc_signature_v1": frozenset({
        "chain", "commitment", "signature", "slot", "block_time",
        "transaction_index", "discovered_at_utc",
        "last_rpc_attempt_at_utc", "last_hydrated_at_utc",
        "rpc_attempt_count", "next_attempt_at_utc", "last_error_code",
        "schema_version",
    }),
    "wallet_rpc_generation_signature_v1": frozenset({
        "generation_id", "chain", "commitment", "signature",
        "history_position",
    }),
    "wallet_rpc_discovery_page_v1": frozenset({
        "page_id", "generation_id", "page_ordinal",
        "requested_before_signature", "outgoing_before_signature",
        "response_signature_count", "response_ordered_digest",
        "queued_signature_count", "queued_ordered_digest",
        "boundary_proof_kind", "boundary_proof_confidence",
        "received_at_utc", "schema_version", "response_items",
    }),
    "wallet_rpc_boundary_proof_promotion_v1": frozenset({
        "promotion_id", "generation_id", "prior_proof_kind",
        "prior_proof_confidence", "prior_proof_page_id",
        "promoted_proof_kind", "promoted_proof_confidence",
        "evidence_signature", "evidence_slot", "evidence_time_utc",
        "evidence_digest", "promoted_at_utc", "schema_version",
    }),
    "wallet_rpc_obligation_v1": frozenset({
        "obligation_id", "generation_id", "stream_id", "chain",
        "commitment", "signature", "wallet_address", "kind", "scope_key",
        "lane", "history_position", "state", "attempt_count",
        "next_attempt_at_utc", "last_error_code", "discovered_at_utc",
        "completion_code", "completed_at_utc", "schema_version",
    }),
    "wallet_rpc_activity_observation_time_v1": frozenset({
        "wallet_address", "signature", "observed_at_utc",
    }),
}


@dataclass(frozen=True)
class ReplayChronologyEventV1:
    sequence: int
    event_id: str
    kind: str
    observed_at_utc: str
    identity: str
    payload_digest: str

    def __post_init__(self):
        if type(self.sequence) is not int or self.sequence < 0:
            raise ValueError("chronology event sequence must be nonnegative")
        if not _SHA256.fullmatch(self.event_id):
            raise ValueError("chronology event ID must be SHA-256")
        if not isinstance(self.kind, str) or not self.kind:
            raise ValueError("chronology event kind required")
        object.__setattr__(self, "observed_at_utc",
                           utc_timestamp(self.observed_at_utc))
        if not isinstance(self.identity, str) or not self.identity:
            raise ValueError("chronology event identity required")
        if not _SHA256.fullmatch(self.payload_digest):
            raise ValueError("chronology event payload digest must be SHA-256")
        expected = hashlib.sha256(canonical_json({
            "sequence": self.sequence,
            "kind": self.kind,
            "observed_at_utc": self.observed_at_utc,
            "identity": self.identity,
            "payload_digest": self.payload_digest,
        })).hexdigest()
        if self.event_id != expected:
            raise ValueError("chronology event hash mismatch")

    @classmethod
    def create(cls, sequence, kind, observed_at_utc, identity, payload):
        observed = utc_timestamp(observed_at_utc)
        payload_digest = hashlib.sha256(canonical_json(payload)).hexdigest()
        event_id = hashlib.sha256(canonical_json({
            "sequence": sequence, "kind": kind,
            "observed_at_utc": observed, "identity": identity,
            "payload_digest": payload_digest,
        })).hexdigest()
        return cls(sequence, event_id, kind, observed, identity,
                   payload_digest)

    @classmethod
    def from_dict(cls, value):
        return cls(**_exact_fields(value, (
            "sequence", "event_id", "kind", "observed_at_utc",
            "identity", "payload_digest"), "replay chronology event"))


@dataclass(frozen=True)
class ReplayChronologyV1:
    events: tuple[ReplayChronologyEventV1, ...]
    state: dict
    state_digest: str
    schema_version: str = REPLAY_CHRONOLOGY_SCHEMA

    def __post_init__(self):
        if self.schema_version != REPLAY_CHRONOLOGY_SCHEMA:
            raise ValueError("unsupported replay chronology schema")
        if (type(self.events) is not tuple or
                any(not isinstance(item, ReplayChronologyEventV1)
                    for item in self.events)):
            raise ValueError("validated replay chronology events required")
        if tuple(item.sequence for item in self.events) != tuple(
                range(len(self.events))):
            raise ValueError("chronology event sequences must be contiguous")
        if not isinstance(self.state, dict) or set(self.state) != set(
                _CHRONOLOGY_TABLE_FIELDS):
            raise ValueError("chronology state tables contradict schema")
        normalized = {}
        for table, expected in _CHRONOLOGY_TABLE_FIELDS.items():
            rows = self.state[table]
            if not isinstance(rows, (list, tuple)):
                raise ValueError("chronology state table must be an array")
            checked = []
            for row in rows:
                if not isinstance(row, dict) or set(row) != expected:
                    raise ValueError(
                        f"chronology {table} row fields contradict schema")
                checked.append(_json_value(dict(row), table))
            normalized[table] = tuple(checked)
        object.__setattr__(self, "state", normalized)
        expected_digest = hashlib.sha256(canonical_json({
            table: list(rows) for table, rows in sorted(normalized.items())
        })).hexdigest()
        if self.state_digest != expected_digest:
            raise ValueError("chronology state hash mismatch")

    @classmethod
    def create(cls, *, events, state):
        normalized = {
            table: tuple(dict(row) for row in rows)
            for table, rows in state.items()
        }
        digest = hashlib.sha256(canonical_json({
            table: list(rows) for table, rows in sorted(normalized.items())
        })).hexdigest()
        return cls(tuple(events), normalized, digest)

    def to_dict(self):
        return {
            "schema_version": self.schema_version,
            "events": [asdict(item) for item in self.events],
            "state": {table: list(rows)
                      for table, rows in sorted(self.state.items())},
            "state_digest": self.state_digest,
        }

    @classmethod
    def from_dict(cls, value):
        fields = _exact_fields(value, (
            "schema_version", "events", "state", "state_digest"),
            "replay chronology")
        if not isinstance(fields["events"], list):
            raise ValueError("chronology events must be an array")
        return cls(
            tuple(ReplayChronologyEventV1.from_dict(item)
                  for item in fields["events"]),
            fields["state"], fields["state_digest"],
            fields["schema_version"])


@dataclass(frozen=True)
class WalletRpcReplayBundleV1:
    bundle_id: str
    chain: str
    commitment: str
    replay_time_utc: str
    quote_policy: ReplayQuotePolicyV1
    wallets: tuple[ReplayWalletHistoryV1, ...]
    lineage_scopes: tuple[ReplayLineageScopeV1, ...]
    source: ReplaySourceV1
    warnings: tuple[str, ...] = ()
    chronology: ReplayChronologyV1 | None = None
    schema_version: str = REPLAY_BUNDLE_SCHEMA_V1

    def __post_init__(self):
        if (self.schema_version not in {
                REPLAY_BUNDLE_SCHEMA_V1, REPLAY_BUNDLE_SCHEMA} or
                self.chain != CHAIN):
            raise ValueError("unsupported replay schema or chain")
        if ((self.schema_version == REPLAY_BUNDLE_SCHEMA) !=
                isinstance(self.chronology, ReplayChronologyV1)):
            raise ValueError(
                "v2 replay bundle requires durable chronology exclusively")
        if not _SHA256.fullmatch(self.bundle_id):
            raise ValueError("replay bundle ID must be SHA-256")
        if self.commitment not in {"confirmed", "finalized"}:
            raise ValueError("unsupported replay commitment")
        object.__setattr__(self, "replay_time_utc",
                           utc_timestamp(self.replay_time_utc))
        if not isinstance(self.quote_policy, ReplayQuotePolicyV1):
            raise ValueError("validated replay quote policy required")
        if type(self.wallets) is not tuple or not self.wallets or any(
                not isinstance(item, ReplayWalletHistoryV1)
                for item in self.wallets):
            raise ValueError("replay bundle requires wallet history")
        addresses = [item.wallet_address for item in self.wallets]
        if addresses != sorted(set(addresses)):
            raise ValueError("replay wallets must be sorted and unique")
        if type(self.lineage_scopes) is not tuple or any(
                not isinstance(item, ReplayLineageScopeV1)
                for item in self.lineage_scopes):
            raise ValueError("validated replay lineage scopes required")
        lineage_ids = [item.lineage.lineage_id for item in self.lineage_scopes]
        if lineage_ids != sorted(set(lineage_ids)):
            raise ValueError("replay lineage scopes must be sorted and unique")
        if not isinstance(self.source, ReplaySourceV1):
            raise ValueError("validated replay source required")
        if (type(self.warnings) is not tuple or
                self.warnings != tuple(sorted(set(self.warnings))) or
                any(not isinstance(item, str) or not item
                    for item in self.warnings)):
            raise ValueError("replay warnings must be sorted unique text")

        shared_facts = {}
        for wallet in self.wallets:
            for item in wallet.signatures:
                fact = item.to_dict(include_observed_at=(
                    self.schema_version == REPLAY_BUNDLE_SCHEMA))
                fact.pop("history_position")
                encoded = canonical_json(fact)
                previous = shared_facts.setdefault(item.signature, encoded)
                if previous != encoded:
                    raise ValueError(
                        "shared replay signature has contradictory evidence "
                        "or provider facts")

    @property
    def wallet_addresses(self):
        return tuple(item.wallet_address for item in self.wallets)

    def payload(self):
        value = {
            "schema_version": self.schema_version,
            "chain": self.chain,
            "commitment": self.commitment,
            "replay_time_utc": self.replay_time_utc,
            "quote_policy": self.quote_policy.to_dict(),
            "wallets": [item.to_dict(include_observed_at=(
                self.schema_version == REPLAY_BUNDLE_SCHEMA))
                for item in self.wallets],
            "lineage_scopes": [item.to_dict()
                               for item in self.lineage_scopes],
            "source": asdict(self.source),
            "warnings": list(self.warnings),
        }
        if self.schema_version == REPLAY_BUNDLE_SCHEMA:
            value["chronology"] = self.chronology.to_dict()
        return value

    def to_dict(self):
        return self.payload() | {"bundle_id": self.bundle_id}

    @classmethod
    def create(cls, *, commitment, replay_time_utc, quote_policy, wallets,
               lineage_scopes=(), source, warnings=(), chronology=None):
        schema_version = (
            REPLAY_BUNDLE_SCHEMA if chronology is not None else
            REPLAY_BUNDLE_SCHEMA_V1)
        provisional = cls(
            "0" * 64, CHAIN, commitment, replay_time_utc, quote_policy,
            tuple(wallets), tuple(lineage_scopes), source,
            tuple(sorted(set(warnings))), chronology, schema_version)
        bundle_id = hashlib.sha256(canonical_json(
            provisional.payload())).hexdigest()
        return replace(provisional, bundle_id=bundle_id)

    @classmethod
    def from_dict(cls, value):
        if not isinstance(value, dict):
            raise ValueError("replay bundle fields contradict replay schema")
        schema_version = value.get("schema_version")
        expected = (
            "schema_version", "bundle_id", "chain", "commitment",
            "replay_time_utc", "quote_policy", "wallets",
            "lineage_scopes", "source", "warnings")
        if schema_version == REPLAY_BUNDLE_SCHEMA:
            expected += ("chronology",)
        fields = _exact_fields(value, expected, "replay bundle")
        if not all(isinstance(fields[name], list)
                   for name in ("wallets", "lineage_scopes", "warnings")):
            raise ValueError("replay bundle collections must be arrays")
        result = cls(
            fields["bundle_id"], fields["chain"], fields["commitment"],
            fields["replay_time_utc"],
            ReplayQuotePolicyV1.from_dict(fields["quote_policy"]),
            tuple(ReplayWalletHistoryV1.from_dict(
                item, include_observed_at=(
                    schema_version == REPLAY_BUNDLE_SCHEMA))
                  for item in fields["wallets"]),
            tuple(ReplayLineageScopeV1.from_dict(item)
                  for item in fields["lineage_scopes"]),
            ReplaySourceV1.from_dict(fields["source"]),
            tuple(fields["warnings"]),
            (ReplayChronologyV1.from_dict(fields["chronology"])
             if schema_version == REPLAY_BUNDLE_SCHEMA else None),
            fields["schema_version"])
        expected = hashlib.sha256(canonical_json(result.payload())).hexdigest()
        if result.bundle_id != expected:
            raise ValueError("replay bundle hash mismatch")
        return result


def load_replay_bundle(path):
    path = Path(path)
    try:
        value = json.loads(path.read_bytes())
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise ValueError("invalid replay bundle JSON") from exc
    return WalletRpcReplayBundleV1.from_dict(value)


def write_replay_bundle(bundle, path):
    if not isinstance(bundle, WalletRpcReplayBundleV1):
        raise ValueError("validated replay bundle required")
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(canonical_json(bundle.to_dict()) + b"\n")
    return path


class ReplayRpcProviderV1:
    """In-memory deterministic implementation of the Wallet RPC interface."""

    def __init__(self, bundle):
        if not isinstance(bundle, WalletRpcReplayBundleV1):
            raise ValueError("validated replay bundle required")
        self.bundle = bundle
        self.signature_calls = []
        self.transaction_calls = []
        self._wallets = {
            item.wallet_address: item for item in bundle.wallets}
        self._signatures = {}
        for wallet in bundle.wallets:
            for item in wallet.signatures:
                self._signatures.setdefault(item.signature, item)

    @staticmethod
    def _raise_scripted(code):
        if code == "TIMEOUT":
            raise TimeoutError("replay scripted timeout")
        if code == "RPC_429":
            raise SolanaActivityRpcError("replay scripted RPC 429")
        if code == "TRANSPORT":
            raise SolanaActivityRpcError("replay scripted transport failure")

    @staticmethod
    def _info(item):
        return SolanaSignatureInfoV1(
            item.signature, item.slot, item.error, item.memo,
            item.block_time, item.confirmation_status,
            item.transaction_index)

    def get_signatures_for_address(self, wallet, **config):
        history = self._wallets.get(wallet)
        if history is None:
            raise ValueError("wallet is absent from replay bundle")
        self.signature_calls.append((wallet, dict(config)))
        if history.discovery_error is not None:
            self._raise_scripted(history.discovery_error)
        rows = [self._info(item) for item in history.signatures]
        if history.boundary is not None:
            boundary = history.boundary
            rows.append(SolanaSignatureInfoV1(
                boundary.signature, boundary.slot, None, None,
                boundary.block_time, self.bundle.commitment,
                boundary.transaction_index))
        before = config.get("before")
        if before is not None:
            matches = [index for index, item in enumerate(rows)
                       if item.signature == before]
            if not matches:
                raise ValueError("unknown replay pagination checkpoint")
            rows = rows[matches[0] + 1:]
        until = config.get("until")
        if until is not None:
            matches = [index for index, item in enumerate(rows)
                       if item.signature == until]
            if matches:
                rows = rows[:matches[0] + 1]
        limit = config.get("limit")
        if type(limit) is not int or limit < 1:
            raise ValueError("replay signature limit must be positive")
        return tuple(rows[:limit])

    def get_transaction(self, signature, **_config):
        self.transaction_calls.append(signature)
        item = self._signatures.get(signature)
        if item is None:
            raise ValueError("signature is absent from replay bundle")
        if item.hydration_error is not None:
            self._raise_scripted(item.hydration_error)
            if item.hydration_error == "UNAVAILABLE":
                return None
            if item.hydration_error == "MALFORMED":
                return {"malformed": True}
        if item.evidence is None:
            return None
        # The bundle already contains validated, immutable normalized evidence.
        # Preserve it byte-for-byte so a live-shadow -> offline-replay roundtrip
        # reproduces functional effect/receipt digests as well as outcomes.
        return item.evidence

    def transaction_observed_at_utc(self, signature):
        """Return captured semantic time separately from replay wall time."""
        item = self._signatures.get(signature)
        if item is None:
            raise ValueError("signature is absent from replay bundle")
        return item.observed_at_utc

    def generation_identity_material(self, wallet, **_context):
        """Keep legacy flat replays stable across artificial page budgets."""
        history = self._wallets.get(wallet)
        if history is None:
            raise ValueError("wallet is absent from replay bundle")
        return tuple((
            item.signature, item.slot, item.block_time,
            item.transaction_index) for item in history.signatures)
