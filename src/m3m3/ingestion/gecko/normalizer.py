"""Normalize GeckoTerminal pool resources without inventing missing values."""
from __future__ import annotations

from dataclasses import dataclass, asdict
import hashlib
import json
from typing import Any

from m3m3.core.identity import canonical_chain


SCHEMA_VERSION = "gecko-pool-observation/v1"
WINDOWS = ("m5", "h1", "h6", "h24")


def _canonical_json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def pool_observation_id(schema_version, chain, view, pool_address, observed_at_utc, raw_hash) -> str:
    identity = (schema_version, chain, view, pool_address, observed_at_utc, raw_hash)
    return hashlib.sha256(_canonical_json(identity).encode("utf-8")).hexdigest()


def _number(value: Any) -> float | None:
    if value is None or value == "":
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _integer(value: Any) -> int | None:
    if value is None or value == "":
        return None
    if isinstance(value, bool):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _relationship_id(resource: dict[str, Any], name: str) -> str | None:
    relation = ((resource.get("relationships") or {}).get(name) or {}).get("data")
    if not isinstance(relation, dict):
        return None
    value = relation.get("id")
    return str(value) if value else None


def _address_from_resource_id(resource_id: str | None) -> str | None:
    if not resource_id or "_" not in resource_id:
        return None
    return resource_id.split("_", 1)[1] or None


def _included_map(payload: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {
        str(resource["id"]): resource
        for resource in payload.get("included", [])
        if isinstance(resource, dict) and resource.get("id")
    }


def _related(
    resource: dict[str, Any],
    included: dict[str, dict[str, Any]],
    name: str,
) -> tuple[str | None, dict[str, Any]]:
    resource_id = _relationship_id(resource, name)
    related = included.get(resource_id or "", {})
    attributes = related.get("attributes") if isinstance(related, dict) else {}
    return resource_id, attributes if isinstance(attributes, dict) else {}


@dataclass(frozen=True)
class GeckoPoolObservation:
    chain: str
    network: str
    view: str
    pool_id: str
    pool_address: str
    pool_name: str | None
    dex_id: str | None
    base_token_address: str | None
    base_token_symbol: str | None
    base_token_name: str | None
    quote_token_address: str | None
    quote_token_symbol: str | None
    quote_token_name: str | None
    pool_created_at: str | None
    base_token_price_usd: float | None
    reserve_usd: float | None
    fdv_usd: float | None
    market_cap_usd: float | None
    volume_m5_usd: float | None
    volume_h1_usd: float | None
    volume_h6_usd: float | None
    volume_h24_usd: float | None
    price_change_m5_pct: float | None
    price_change_h1_pct: float | None
    price_change_h6_pct: float | None
    price_change_h24_pct: float | None
    buys_m5: int | None
    sells_m5: int | None
    buys_h1: int | None
    sells_h1: int | None
    buys_h6: int | None
    sells_h6: int | None
    buys_h24: int | None
    sells_h24: int | None
    observed_at_utc: str
    raw_hash: str
    raw_reference: str
    schema_version: str = SCHEMA_VERSION

    @property
    def observation_id(self) -> str:
        return pool_observation_id(
            self.schema_version,
            self.chain,
            self.view,
            self.pool_address,
            self.observed_at_utc,
            self.raw_hash,
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self) | {"observation_id": self.observation_id}


def normalize_pool_payload(
    payload: dict[str, Any],
    *,
    chain: str,
    network: str,
    view: str,
    observed_at_utc: str,
    raw_reference: str,
) -> tuple[GeckoPoolObservation, ...]:
    """Normalize one JSON:API pool list response.

    Missing provider values remain None. They are never coerced to numerical
    zero, preserving M3M3's missing != zero invariant.
    """
    if not isinstance(payload, dict) or not isinstance(payload.get("data"), list):
        raise ValueError("Gecko pool payload must contain data[]")
    canonical = canonical_chain(chain)
    raw_hash = hashlib.sha256(_canonical_json(payload).encode("utf-8")).hexdigest()
    included = _included_map(payload)
    observations: list[GeckoPoolObservation] = []

    for resource in payload["data"]:
        if not isinstance(resource, dict) or resource.get("type") != "pool":
            continue
        attributes = resource.get("attributes")
        if not isinstance(attributes, dict):
            continue
        pool_address = attributes.get("address")
        pool_id = resource.get("id")
        if not pool_address or not pool_id:
            continue

        base_id, base_attrs = _related(resource, included, "base_token")
        quote_id, quote_attrs = _related(resource, included, "quote_token")
        dex_id = _relationship_id(resource, "dex")
        volume = attributes.get("volume_usd") or {}
        changes = attributes.get("price_change_percentage") or {}
        transactions = attributes.get("transactions") or {}
        if not isinstance(volume, dict):
            volume = {}
        if not isinstance(changes, dict):
            changes = {}
        if not isinstance(transactions, dict):
            transactions = {}

        tx_windows: dict[str, dict[str, Any]] = {}
        for window in WINDOWS:
            value = transactions.get(window) or {}
            tx_windows[window] = value if isinstance(value, dict) else {}

        base_address = base_attrs.get("address") or _address_from_resource_id(base_id)
        quote_address = quote_attrs.get("address") or _address_from_resource_id(quote_id)

        observations.append(
            GeckoPoolObservation(
                chain=canonical,
                network=str(network),
                view=str(view),
                pool_id=str(pool_id),
                pool_address=str(pool_address),
                pool_name=str(attributes["name"]) if attributes.get("name") else None,
                dex_id=dex_id,
                base_token_address=str(base_address) if base_address else None,
                base_token_symbol=(
                    str(base_attrs["symbol"]) if base_attrs.get("symbol") else None
                ),
                base_token_name=str(base_attrs["name"]) if base_attrs.get("name") else None,
                quote_token_address=str(quote_address) if quote_address else None,
                quote_token_symbol=(
                    str(quote_attrs["symbol"]) if quote_attrs.get("symbol") else None
                ),
                quote_token_name=(
                    str(quote_attrs["name"]) if quote_attrs.get("name") else None
                ),
                pool_created_at=(
                    str(attributes["pool_created_at"])
                    if attributes.get("pool_created_at")
                    else None
                ),
                base_token_price_usd=_number(attributes.get("base_token_price_usd")),
                reserve_usd=_number(attributes.get("reserve_in_usd")),
                fdv_usd=_number(attributes.get("fdv_usd")),
                market_cap_usd=_number(attributes.get("market_cap_usd")),
                volume_m5_usd=_number(volume.get("m5")),
                volume_h1_usd=_number(volume.get("h1")),
                volume_h6_usd=_number(volume.get("h6")),
                volume_h24_usd=_number(volume.get("h24")),
                price_change_m5_pct=_number(changes.get("m5")),
                price_change_h1_pct=_number(changes.get("h1")),
                price_change_h6_pct=_number(changes.get("h6")),
                price_change_h24_pct=_number(changes.get("h24")),
                buys_m5=_integer(tx_windows["m5"].get("buys")),
                sells_m5=_integer(tx_windows["m5"].get("sells")),
                buys_h1=_integer(tx_windows["h1"].get("buys")),
                sells_h1=_integer(tx_windows["h1"].get("sells")),
                buys_h6=_integer(tx_windows["h6"].get("buys")),
                sells_h6=_integer(tx_windows["h6"].get("sells")),
                buys_h24=_integer(tx_windows["h24"].get("buys")),
                sells_h24=_integer(tx_windows["h24"].get("sells")),
                observed_at_utc=str(observed_at_utc),
                raw_hash=raw_hash,
                raw_reference=str(raw_reference),
            )
        )

    return tuple(observations)


__all__ = [
    "GeckoPoolObservation",
    "SCHEMA_VERSION",
    "WINDOWS",
    "normalize_pool_payload",
]
