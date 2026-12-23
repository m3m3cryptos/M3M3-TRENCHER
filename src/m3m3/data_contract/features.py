"""Declarative, versioned feature definitions for the next M3M3 data contract.

This registry is intentionally independent from the V3.3.6 feature lists.  It
defines the values a future collector, dataset builder and inference boundary
must agree on; importing it does not alter any legacy path.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass
from enum import Enum
from hashlib import sha256
import json
from types import MappingProxyType
from typing import Iterable, Mapping


FEATURE_CONTRACT_ID = "m3m3-feature-contract/v1"
DERIVATION_VERSION = "core-derived/v1"
GECKO_SWAP_COUNT_REDUCER = "gecko-swap-count/v1"
SUPPORTED_CHAINS = frozenset({"SOL", "ROBINHOOD"})


class FeatureRole(str, Enum):
    """The feature's intended eligibility for future models."""

    CORE = "CORE"
    OPTIONAL = "OPTIONAL"
    RESEARCH = "RESEARCH"


@dataclass(frozen=True)
class FeatureDefinition:
    """One deterministic feature-contract entry.

    ``nullable`` permits an explicit non-value availability state.  It never
    authorizes representing an unavailable value as numeric zero.
    """

    canonical_name: str
    dtype: str
    unit: str
    role: FeatureRole
    applicable_chains: frozenset[str]
    nullable: bool
    zero_is_valid: bool
    derivation: str | None
    derivation_version: str | None
    required_for_accept: bool
    description: str

    def __post_init__(self) -> None:
        if not self.canonical_name or not self.canonical_name.isidentifier():
            raise ValueError("canonical_name must be a non-empty Python-style identifier")
        if self.dtype not in {"number", "integer", "ratio", "boolean"}:
            raise ValueError(f"unsupported dtype: {self.dtype}")
        if not self.unit:
            raise ValueError("unit is required")
        chains = frozenset(str(chain).upper() for chain in self.applicable_chains)
        if not chains or not chains <= SUPPORTED_CHAINS:
            raise ValueError("applicable_chains must be a non-empty subset of supported chains")
        object.__setattr__(self, "applicable_chains", chains)
        if self.derivation is None and self.derivation_version is not None:
            raise ValueError("derivation_version requires a derivation")
        if self.derivation is not None and not self.derivation_version:
            raise ValueError("derived features require derivation_version")

    def manifest_entry(self) -> dict[str, object]:
        """Return a JSON-safe, deterministic description of this feature."""
        entry = asdict(self)
        entry["role"] = self.role.value
        entry["applicable_chains"] = sorted(self.applicable_chains)
        return entry


def _core(
    name: str,
    dtype: str,
    unit: str,
    description: str,
    *,
    zero_is_valid: bool = True,
    derivation: str | None = None,
) -> FeatureDefinition:
    return FeatureDefinition(
        canonical_name=name,
        dtype=dtype,
        unit=unit,
        role=FeatureRole.CORE,
        applicable_chains=SUPPORTED_CHAINS,
        nullable=True,
        zero_is_valid=zero_is_valid,
        derivation=derivation,
        derivation_version=DERIVATION_VERSION if derivation else None,
        required_for_accept=True,
        description=description,
    )


CORE_FEATURE_DEFINITIONS = (
    _core("liquidity_usd", "number", "USD", "Observed provider liquidity in USD.", zero_is_valid=False),
    _core("holder_count", "integer", "count", "Observed number of holders."),
    _core("volume_24h_usd", "number", "USD", "Observed rolling 24-hour traded volume in USD."),
    _core("volume_1h_usd", "number", "USD", "Observed rolling one-hour traded volume in USD."),
    _core("buy_count_24h", "integer", "count", "Observed rolling 24-hour buy transaction count."),
    _core("sell_count_24h", "integer", "count", "Observed rolling 24-hour sell transaction count."),
    _core("swap_count_24h", "integer", "count", "Observed rolling 24-hour swap transaction count."),
    _core(
        "buy_tx_share_24h",
        "ratio",
        "ratio",
        "buy_count_24h / (buy_count_24h + sell_count_24h), only with observed positive denominator.",
        derivation="buy_count_24h / (buy_count_24h + sell_count_24h)",
    ),
    _core(
        "average_swap_usd_24h",
        "number",
        "USD",
        "volume_24h_usd / swap_count_24h, only with observed positive denominator.",
        derivation="volume_24h_usd / swap_count_24h",
    ),
)


OPTIONAL_FEATURE_DEFINITIONS = (
    FeatureDefinition(
        "market_cap_usd", "number", "USD", FeatureRole.OPTIONAL, SUPPORTED_CHAINS,
        True, False, None, None, False,
        "Observed market capitalization in USD with an explicit market-cap source.",
    ),
    FeatureDefinition(
        "price_usd", "number", "USD", FeatureRole.OPTIONAL, SUPPORTED_CHAINS,
        True, False, None, None, False,
        "Observed scalar token price in USD; provider objects are not valid values.",
    ),
    FeatureDefinition(
        "market_cap_delta_pct", "number", "percent", FeatureRole.OPTIONAL, SUPPORTED_CHAINS,
        True, True, "(market_cap_usd / previous_market_cap_usd - 1) * 100", "temporal-derived/v1", False,
        "Change in market cap against a prior valid observation of the same token.",
    ),
    FeatureDefinition(
        "security_honeypot", "boolean", "boolean", FeatureRole.OPTIONAL, SUPPORTED_CHAINS,
        True, True, None, None, False,
        "Provider security assessment; UNKNOWN must remain distinct from false.",
    ),
)


RESEARCH_FEATURE_DEFINITIONS = (
    FeatureDefinition(
        "bundler_rate", "ratio", "ratio", FeatureRole.RESEARCH, SUPPORTED_CHAINS,
        True, True, None, None, False,
        "Research-only until provider amount/share semantics are explicitly versioned.",
    ),
    FeatureDefinition(
        "entrapment_ratio", "ratio", "ratio", FeatureRole.RESEARCH, SUPPORTED_CHAINS,
        True, True, None, None, False,
        "Research-only until provider methodology is validated across chains.",
    ),
)


FEATURE_DEFINITIONS = CORE_FEATURE_DEFINITIONS + OPTIONAL_FEATURE_DEFINITIONS + RESEARCH_FEATURE_DEFINITIONS


def build_registry(definitions: Iterable[FeatureDefinition]) -> Mapping[str, FeatureDefinition]:
    """Build an immutable registry, rejecting duplicate canonical names."""
    registry: dict[str, FeatureDefinition] = {}
    for definition in definitions:
        if definition.canonical_name in registry:
            raise ValueError(f"duplicate feature definition: {definition.canonical_name}")
        registry[definition.canonical_name] = definition
    return MappingProxyType(registry)


FEATURE_REGISTRY = build_registry(FEATURE_DEFINITIONS)
CORE_FEATURE_NAMES = tuple(definition.canonical_name for definition in CORE_FEATURE_DEFINITIONS)


def contract_manifest(definitions: Iterable[FeatureDefinition] = FEATURE_DEFINITIONS) -> dict[str, object]:
    """Return the stable manifest used as the contract's hash input."""
    entries = sorted(
        (definition.manifest_entry() for definition in definitions),
        key=lambda entry: str(entry["canonical_name"]),
    )
    return {"contract_id": FEATURE_CONTRACT_ID, "features": entries}


def canonical_contract_json(definitions: Iterable[FeatureDefinition] = FEATURE_DEFINITIONS) -> str:
    """Serialize semantic contract content without timestamps or runtime values."""
    return json.dumps(contract_manifest(definitions), sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def contract_hash(definitions: Iterable[FeatureDefinition] = FEATURE_DEFINITIONS) -> str:
    """Return the SHA-256 hash of the canonical feature-contract manifest."""
    return sha256(canonical_contract_json(definitions).encode("utf-8")).hexdigest()


FEATURE_CONTRACT_HASH = contract_hash()


__all__ = [
    "CORE_FEATURE_DEFINITIONS", "CORE_FEATURE_NAMES", "DERIVATION_VERSION",
    "FEATURE_CONTRACT_HASH", "FEATURE_CONTRACT_ID", "FEATURE_DEFINITIONS",
    "FEATURE_REGISTRY", "FeatureDefinition", "FeatureRole", "OPTIONAL_FEATURE_DEFINITIONS",
    "RESEARCH_FEATURE_DEFINITIONS", "SUPPORTED_CHAINS", "build_registry",
    "canonical_contract_json", "contract_hash", "contract_manifest",
]
