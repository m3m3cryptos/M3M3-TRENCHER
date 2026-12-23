"""Shared field selection for the consumers of canonical fused evidence."""
from __future__ import annotations

from dataclasses import dataclass
from math import isfinite
from typing import Any

from m3m3.data_contract.observation import Availability
from m3m3.decision.signal_contract_v1 import canonical_digest, canonical_utc
from m3m3.fusion.v1 import CanonicalFusedSnapshotV1, DERIVED_OPERANDS, field_digest

ACTIVITY_FIELDS = (
    "buy_count_24h", "sell_count_24h", "swap_count_24h", "volume_1h_usd", "volume_24h_usd",
)
MARKET_FIELDS = ("price_usd", "market_cap_usd", "holder_count", *ACTIVITY_FIELDS, "buy_tx_share_24h")
COMPONENT_FIELDS = {
    "market": MARKET_FIELDS, "liquidity": ("liquidity_usd", "market_cap_usd"),
    "holder": ("holder_count",), "activity": ACTIVITY_FIELDS,
}
FUSED_PROJECTION_VERSION = "m3m3-fused-field-projection/v1"


def has_field_provenance_v1(snapshot: CanonicalFusedSnapshotV1) -> bool:
    anchor = canonical_utc(snapshot.time.fused_at_utc)
    return snapshot.time.available_at_utc is not None or any(
        field.source_digest is not None or (field.availability is Availability.VALUE
            and field.source_observed_at is not None and canonical_utc(field.source_observed_at) != anchor)
        for field in snapshot.features.values()
    )


@dataclass(frozen=True)
class FusedProjectionV1:
    values: dict[str, Any]
    references: dict[str, Any]
    observed_at_utc: str
    source_identity: str


def project_fused_v1(snapshot: CanonicalFusedSnapshotV1, component: str) -> FusedProjectionV1 | None:
    references = {}
    values = {}
    for name in COMPONENT_FIELDS[component]:
        field = snapshot.features.get(name)
        if field is None or field.availability is not Availability.VALUE or field.source_observed_at is None:
            continue
        if isinstance(field.value, bool) or not isfinite(float(field.value)) or field.value < 0:
            continue
        observed = canonical_utc(field.source_observed_at)
        available = canonical_utc(field.source_available_at or snapshot.time.fused_at_utc)
        publication = canonical_utc(snapshot.time.available_at_utc or snapshot.time.fused_at_utc)
        roles = DERIVED_OPERANDS.get(name, ())
        if roles and field.source_digest is None:
            if any(role not in references for role in roles):
                continue
            observed = min(references[role]["observed_at_utc"] for role in roles)
        if not observed <= available <= publication:
            raise ValueError("fused field chronology mismatch")
        if field.source_digest is not None:
            if field_digest(field.as_observation_value()) != field.source_digest:
                raise ValueError("fused field digest mismatch")
            if roles and (field.operands != roles
                    or observed != min(references[role]["observed_at_utc"] for role in field.operands)):
                raise ValueError("fused derivation input mismatch")
        if component in {"holder", "activity"} and name.endswith(("_count", "_count_24h")):
            if not float(field.value).is_integer():
                continue
            values[name] = int(field.value)
        else:
            values[name] = field.value
        references[name] = {
            "observed_at_utc": observed,
            **({"available_at_utc": available} if field.source_available_at is not None else {}),
            "source_identifier": field.source_identifier, "observation_id": field.source_observation_id,
            "source_path": field.source_path, "digest": field.source_digest or field_digest(field.as_observation_value()),
            "reducer": field.derivation_version, "operands": list(roles),
            **({"source_operands": list(field.source_operands)} if field.source_operands else {}),
        }
    if not references or (component == "liquidity" and "liquidity_usd" not in references):
        return None
    if component == "liquidity" and "market_cap_usd" in references:
        references["liquidity_to_market_cap_ratio"] = {
            "reducer": "m3m3-liquidity-signal-adapter/v1",
            "operands": ["liquidity_usd", "market_cap_usd"],
        }
    observed = references["liquidity_usd"]["observed_at_utc"] if component == "liquidity" else min(
        field["observed_at_utc"] for field in references.values()
    )
    identity = canonical_digest([FUSED_PROJECTION_VERSION, component, snapshot.identity.chain,
                                 snapshot.identity.address, references, values])
    return FusedProjectionV1(values, references, observed, identity)
