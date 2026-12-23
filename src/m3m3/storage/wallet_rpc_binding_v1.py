"""Deterministic Wallet RPC activation and functional DB-set bindings."""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json

from m3m3.storage.database_identity_v1 import DatabaseIdentityV1


BINDING_VERSION = "m3m3-wallet-rpc-activation-binding/v1"
FUNCTIONAL_ROLES = (
    "activity", "lineage", "market_watch", "trades", "transfers",
)


def _digest(value):
    payload = json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode()).hexdigest()


def _text(value, name):
    if not isinstance(value, str) or not value or value != value.strip():
        raise ValueError(f"{name} required")
    return value


@dataclass(frozen=True)
class WalletRpcFunctionalDatabaseSetV1:
    entries: tuple[tuple[str, str], ...]
    functional_set_id: str

    def __post_init__(self):
        if (type(self.entries) is not tuple or
                tuple(sorted(self.entries)) != self.entries or
                tuple(role for role, _instance in self.entries) !=
                FUNCTIONAL_ROLES or
                any(not isinstance(instance, str) or len(instance) != 32
                    for _role, instance in self.entries)):
            raise ValueError("complete ordered functional database set required")
        expected = _digest({
            "binding_version": BINDING_VERSION,
            "functional_databases": self.entries,
        })
        if self.functional_set_id != expected:
            raise ValueError("functional database set digest mismatch")

    def roles_json(self):
        return json.dumps(
            self.entries, ensure_ascii=False, separators=(",", ":"))


@dataclass(frozen=True)
class WalletRpcActivationBindingV1:
    activation_id: str
    campaign_id: str
    functional_set_id: str
    functional_roles_json: str
    work_schema_version: str
    binding_digest: str
    created_at_utc: str
    binding_version: str = BINDING_VERSION

    def __post_init__(self):
        for value, name in (
                (self.activation_id, "activation ID"),
                (self.campaign_id, "campaign ID"),
                (self.functional_set_id, "functional set ID"),
                (self.functional_roles_json, "functional roles"),
                (self.work_schema_version, "work schema version"),
                (self.created_at_utc, "binding creation timestamp")):
            _text(value, name)
        if self.binding_version != BINDING_VERSION:
            raise ValueError("unsupported wallet RPC binding version")
        if len(self.functional_set_id) != 64 or len(self.binding_digest) != 64:
            raise ValueError("wallet RPC binding digests must be SHA-256")
        entries = tuple(tuple(item) for item in json.loads(
            self.functional_roles_json))
        functional = WalletRpcFunctionalDatabaseSetV1(
            entries, self.functional_set_id)
        expected = activation_binding_digest(
            activation_id=self.activation_id,
            campaign_id=self.campaign_id,
            functional_set=functional,
            work_schema_version=self.work_schema_version)
        if self.binding_digest != expected:
            raise ValueError("wallet RPC activation binding digest mismatch")


def functional_database_set(*, activity_store, trade_store, transfer_store,
                            lineage_store, market_watch_store):
    stores = {
        "activity": activity_store,
        "trades": trade_store,
        "transfers": transfer_store,
        "lineage": lineage_store,
        "market_watch": market_watch_store,
    }
    entries = []
    for role in FUNCTIONAL_ROLES:
        identity = getattr(stores[role], "database_identity", None)
        if not isinstance(identity, DatabaseIdentityV1) or identity.role != role:
            raise ValueError(f"{role} store lacks its durable database identity")
        entries.append((role, identity.database_instance_id))
    entries = tuple(sorted(entries))
    return WalletRpcFunctionalDatabaseSetV1(
        entries,
        _digest({
            "binding_version": BINDING_VERSION,
            "functional_databases": entries,
        }))


def activation_binding_digest(*, activation_id, campaign_id,
                              functional_set, work_schema_version):
    if not isinstance(functional_set, WalletRpcFunctionalDatabaseSetV1):
        raise ValueError("validated functional database set required")
    return _digest({
        "activation_id": _text(activation_id, "activation ID"),
        "binding_version": BINDING_VERSION,
        "campaign_id": _text(campaign_id, "campaign ID"),
        "functional_databases": functional_set.entries,
        "functional_set_id": functional_set.functional_set_id,
        "work_schema_version": _text(
            work_schema_version, "work schema version"),
    })


def create_activation_binding(*, activation_id, campaign_id,
                              functional_set, work_schema_version,
                              created_at_utc):
    digest = activation_binding_digest(
        activation_id=activation_id, campaign_id=campaign_id,
        functional_set=functional_set,
        work_schema_version=work_schema_version)
    return WalletRpcActivationBindingV1(
        activation_id, campaign_id, functional_set.functional_set_id,
        functional_set.roles_json(), work_schema_version, digest,
        created_at_utc)
