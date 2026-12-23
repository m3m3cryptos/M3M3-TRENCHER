"""Deterministic V1 fusion of immutable shadow observations.

This module is deliberately downstream of normalization: it selects values
from already persisted source observations and never changes their semantics.
Its campaign mode uses explicit provider anchors as an ``as_of`` boundary,
considering only same-token observations at or before that anchor.  That makes
reconstructed snapshots reproducible and prevents future source data from
leaking into a historical fused snapshot.  GMGN remains supported, but is not
the only provider capable of advancing fusion.
"""
from __future__ import annotations

from bisect import bisect_left, bisect_right
from dataclasses import asdict, dataclass, replace
from datetime import datetime, timezone
from functools import lru_cache
from hashlib import sha256
import json
from numbers import Real
from types import MappingProxyType
from typing import Any, Callable, Iterable, Mapping
from uuid import NAMESPACE_URL, uuid5

from m3m3.data_contract.features import (
    CORE_FEATURE_NAMES,
    FEATURE_CONTRACT_HASH,
    FEATURE_CONTRACT_ID,
    FEATURE_REGISTRY,
    GECKO_SWAP_COUNT_REDUCER,
    SUPPORTED_CHAINS,
)
from m3m3.data_contract.normalized import (
    NORMALIZATION_SCHEMA_VERSION,
    NormalizedObservationV1,
    ObservationIdentity,
    ObservationProvenance,
    ObservationTimes,
)
from m3m3.data_contract.observation import (
    Availability,
    ObservationValue,
    derive_core_features,
    validate_observation_value,
)
from m3m3.data_contract.quality import DataQualityEvaluation, evaluate_data_quality


FUSION_VERSION = "m3m3-fusion/v1"
FUSION_POLICY_VERSION = "m3m3-fusion-policy/v1"
FUSION_SCHEMA_VERSION = "m3m3-canonical-fused-snapshot/v1"
FUSION_SOURCE_IDENTIFIER = "M3M3:fusion/v1"
DERIVED_FUSION_SOURCE_IDENTIFIER = "M3M3:fusion-derived/v1"
TRENCHES_SOURCE_IDENTIFIER = "GMGN:market/trenches"
TOKEN_INFO_SOURCE_IDENTIFIER = "GMGN:token/info"
GECKO_POOL_SOURCE_IDENTIFIER = "GECKO:pool"
FUSION_ANCHOR_SOURCE_IDENTIFIERS = frozenset({
    TOKEN_INFO_SOURCE_IDENTIFIER,
    GECKO_POOL_SOURCE_IDENTIFIER,
})
# Recency remains the primary selector.  Equal-time observations use an
# explicit source policy rather than SQLite/insertion/UUID order: the existing
# public DEX path is primary and GMGN remains optional enrichment.
SOURCE_PRIORITY = {
    TRENCHES_SOURCE_IDENTIFIER: 10,
    TOKEN_INFO_SOURCE_IDENTIFIER: 20,
    GECKO_POOL_SOURCE_IDENTIFIER: 30,
}

DIRECT_FEATURE_NAMES = (
    "liquidity_usd", "holder_count", "volume_24h_usd", "volume_1h_usd",
    "buy_count_24h", "sell_count_24h", "swap_count_24h", "price_usd", "market_cap_usd",
)
DERIVED_FEATURE_NAMES = ("buy_tx_share_24h", "average_swap_usd_24h")
DERIVED_OPERANDS = dict(zip(DERIVED_FEATURE_NAMES, (
    ("buy_count_24h", "sell_count_24h"), ("volume_24h_usd", "swap_count_24h"),
), strict=True))
LATEST_VALID_FEATURE_NAMES = (
    "holder_count", "volume_24h_usd", "buy_count_24h", "sell_count_24h", "swap_count_24h",
)
FIELD_SELECTION_ORDER = (
    "liquidity_usd", "volume_1h_usd", *LATEST_VALID_FEATURE_NAMES, "price_usd", "market_cap_usd",
)
VOLUME_1H_SOURCES = frozenset({TOKEN_INFO_SOURCE_IDENTIFIER, GECKO_POOL_SOURCE_IDENTIFIER})


@lru_cache(maxsize=8192)
def _parse_utc(value: str) -> datetime:
    if not isinstance(value, str) or not value:
        raise ValueError("timestamp must be a non-empty ISO-8601 UTC string")
    try:
        parsed = datetime.fromisoformat(value[:-1] + "+00:00" if value.endswith("Z") else value)
    except ValueError as exc:
        raise ValueError("timestamp must be ISO-8601") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("timestamp must include a timezone")
    return parsed.astimezone(timezone.utc)


def _canonical_utc(value: str | datetime) -> str:
    parsed = _parse_utc(value) if isinstance(value, str) else value
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("timestamp must include a timezone")
    return parsed.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _is_positive(value: Any) -> bool:
    return isinstance(value, Real) and not isinstance(value, bool) and float(value) > 0


def _source_sort_key(source: "SourceObservation") -> tuple[datetime, int, str]:
    return (
        _parse_utc(source.captured_at_utc),
        SOURCE_PRIORITY.get(source.source_identifier, 0),
        source.observation_id,
    )


def is_fusion_anchor(source: "SourceObservation") -> bool:
    """Return whether an observation can define a deterministic fusion time."""
    if source.source_identifier not in FUSION_ANCHOR_SOURCE_IDENTIFIERS:
        return False
    if source.source_identifier == TOKEN_INFO_SOURCE_IDENTIFIER:
        return True  # Preserve the validated GMGN behavior, including REJECT snapshots.
    return any(
        value.availability is Availability.VALUE
        for name, value in source.features.items()
        if name in DIRECT_FEATURE_NAMES
    )


@dataclass(frozen=True)
class FusionPolicyV1:
    """Explicit and serializable V1 source-age policy."""

    max_source_age_seconds: float = 120.0
    policy_version: str = FUSION_POLICY_VERSION

    def __post_init__(self) -> None:
        if isinstance(self.max_source_age_seconds, bool) or not isinstance(self.max_source_age_seconds, Real):
            raise ValueError("max_source_age_seconds must be a non-negative number")
        if float(self.max_source_age_seconds) < 0:
            raise ValueError("max_source_age_seconds must be non-negative")
        if not isinstance(self.policy_version, str) or not self.policy_version.strip():
            raise ValueError("policy_version is required")

    @property
    def policy_hash(self) -> str:
        payload = json.dumps(
            {"policy_version": self.policy_version, "max_source_age_seconds": float(self.max_source_age_seconds)},
            sort_keys=True,
            separators=(",", ":"),
        )
        return sha256(payload.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class FusedIdentity:
    snapshot_id: str
    chain: str
    address: str

    def validate(self) -> tuple[str, ...]:
        errors: list[str] = []
        if not isinstance(self.snapshot_id, str) or not self.snapshot_id.strip():
            errors.append("identity.snapshot_id is required")
        if not isinstance(self.chain, str) or self.chain.upper() not in SUPPORTED_CHAINS:
            errors.append("identity.chain is unsupported")
        if not isinstance(self.address, str) or not self.address.strip():
            errors.append("identity.address is required")
        return tuple(errors)


@dataclass(frozen=True)
class FusedTime:
    fused_at_utc: str
    available_at_utc: str | None = None
    source_cutoff_utc: str | None = None
    source_highwater: int | None = None

    def validate(self) -> tuple[str, ...]:
        try:
            _parse_utc(self.fused_at_utc)
            if self.available_at_utc is not None and _parse_utc(self.available_at_utc) < _parse_utc(self.fused_at_utc):
                return ("time.available_at_utc precedes the anchor",)
        except ValueError:
            return ("time.fused_at_utc must be timezone-aware ISO-8601",)
        return ()


@dataclass(frozen=True)
class FusedFeatureValue:
    """A fused value with feature-level source provenance.

    ``source_observation_id`` points to immutable ``shadow_v1_observations``
    evidence when a source was considered.  A deliberately unavailable fused
    value can retain that pointer, so policy decisions remain explainable.
    """

    value: Any | None
    availability: Availability
    unit: str | None
    source_identifier: str | None
    source_observation_id: str | None
    source_path: str | None
    source_observed_at: str | None
    age_seconds: float | None
    quality_status: str | None
    derivation_version: str | None = None
    source_digest: str | None = None
    source_available_at: str | None = None
    operands: tuple[str, ...] = ()
    source_operands: tuple[dict[str, Any], ...] = ()

    def __post_init__(self) -> None:
        if not isinstance(self.availability, Availability):
            object.__setattr__(self, "availability", Availability(self.availability))
        if self.availability is Availability.VALUE and self.value is None:
            raise ValueError("VALUE availability requires a non-None value")
        if self.availability is not Availability.VALUE and self.value is not None:
            raise ValueError("non-VALUE availability requires value=None")
        if self.source_observed_at is not None:
            _parse_utc(self.source_observed_at)
        if self.source_available_at is not None:
            _parse_utc(self.source_available_at)
        object.__setattr__(self, "operands", tuple(self.operands))
        object.__setattr__(self, "source_operands", tuple(self.source_operands))
        if self.age_seconds is not None and (
            isinstance(self.age_seconds, bool) or not isinstance(self.age_seconds, Real) or self.age_seconds < 0
        ):
            raise ValueError("age_seconds must be a non-negative number or None")
        if self.source_observation_id is not None and not self.source_identifier:
            raise ValueError("source_identifier is required with source_observation_id")

    def to_dict(self) -> dict[str, Any]:
        result = asdict(self)
        result["availability"] = self.availability.value
        result["operands"] = list(self.operands)
        result["source_operands"] = list(self.source_operands)
        for key in ("source_digest", "source_available_at", "operands", "source_operands"):
            if not result[key]:
                del result[key]
        return result

    def as_observation_value(self) -> ObservationValue:
        return ObservationValue(
            self.value,
            self.availability,
            self.unit,
            self.source_path,
            self.source_observed_at,
            self.derivation_version,
            self.quality_status,
        )


@dataclass(frozen=True)
class FusedProvenance:
    fusion_version: str
    fusion_policy_version: str
    fusion_policy_hash: str
    max_source_age_seconds: float
    feature_contract_hash: str
    contributing_observation_ids: tuple[str, ...]

    def __post_init__(self) -> None:
        if not self.fusion_version or not self.fusion_policy_version or not self.fusion_policy_hash:
            raise ValueError("fusion provenance versions and hash are required")
        if not self.feature_contract_hash:
            raise ValueError("feature_contract_hash is required")
        if self.max_source_age_seconds < 0:
            raise ValueError("max_source_age_seconds must be non-negative")
        if tuple(sorted(set(self.contributing_observation_ids))) != self.contributing_observation_ids:
            raise ValueError("contributing_observation_ids must be sorted and unique")


@dataclass(frozen=True)
class CanonicalFusedSnapshotV1:
    """Canonical, source-aware output of the V1 fusion layer."""

    identity: FusedIdentity
    time: FusedTime
    features: Mapping[str, FusedFeatureValue]
    provenance: FusedProvenance

    def __post_init__(self) -> None:
        object.__setattr__(self, "features", MappingProxyType(dict(self.features)))

    def to_dict(self) -> dict[str, Any]:
        time = {key: value for key, value in asdict(self.time).items() if value is not None}
        return {"identity": asdict(self.identity), "time": time,
                "features": {name: value.to_dict() for name, value in self.features.items()},
                "provenance": asdict(self.provenance)}

    def validate(self) -> tuple[str, ...]:
        errors = list(self.identity.validate()) + list(self.time.validate())
        for name in CORE_FEATURE_NAMES:
            if name not in self.features:
                errors.append(f"missing core feature: {name}")
        chain = self.identity.chain.upper() if isinstance(self.identity.chain, str) else ""
        for name, value in self.features.items():
            definition = FEATURE_REGISTRY.get(name)
            if definition is None:
                errors.append(f"unknown feature: {name}")
                continue
            if chain not in definition.applicable_chains:
                errors.append(f"feature not applicable to chain: {name}")
            errors.extend(f"{name}: {error}" for error in validate_observation_value(definition, value.as_observation_value()))
        return tuple(errors)

    def as_quality_observation(self) -> NormalizedObservationV1:
        """Adapt fused values to the existing quality evaluator only."""
        return NormalizedObservationV1(
            identity=ObservationIdentity(
                observation_id=self.identity.snapshot_id,
                chain=self.identity.chain,
                address=self.identity.address,
            ),
            time=ObservationTimes(self.time.fused_at_utc, None, self.time.fused_at_utc),
            provenance=ObservationProvenance(
                source_provider="M3M3_FUSION",
                source_identifier=FUSION_SOURCE_IDENTIFIER,
                parser_version=FUSION_VERSION,
                raw_schema_version=FUSION_SCHEMA_VERSION,
                normalization_schema_version=NORMALIZATION_SCHEMA_VERSION,
                feature_contract_version=FEATURE_CONTRACT_ID,
            ),
            features={name: value.as_observation_value() for name, value in self.features.items()},
        )


@dataclass(frozen=True)
class SourceObservation:
    """Minimal immutable source record consumed by the fusion engine."""

    observation_id: str
    chain: str
    address: str
    captured_at_utc: str
    source_identifier: str
    features: Mapping[str, ObservationValue]
    raw_zero_features: frozenset[str] = frozenset()
    available_at_utc: str | None = None
    ingest_sequence: int | None = None
    source_stream_id: str | None = None

    def __post_init__(self) -> None:
        _parse_utc(self.captured_at_utc)
        if self.available_at_utc is not None:
            _parse_utc(self.available_at_utc)
        if not self.observation_id or not self.chain or not self.address or not self.source_identifier:
            raise ValueError("source observation identity and source_identifier are required")
        object.__setattr__(self, "features", MappingProxyType(dict(self.features)))
        object.__setattr__(self, "raw_zero_features", frozenset(self.raw_zero_features))


@dataclass(frozen=True)
class FusedSnapshotCandidate:
    snapshot: CanonicalFusedSnapshotV1
    quality: DataQualityEvaluation
    liquidity_recovered_from_trenches_zero: bool


def _source_value(source: SourceObservation, feature: str) -> ObservationValue | None:
    return source.features.get(feature)


def field_digest(value: ObservationValue) -> str:
    content = {"value": value.value, "unit": value.unit, "availability": value.availability.value,
               "path": value.source_path, "reducer": value.derivation_version}
    encoded = json.dumps(content, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False)
    return sha256(("m3m3-fusion-field/v1|" + encoded).encode("ascii")).hexdigest()


def _source_operands(source: SourceObservation, value: ObservationValue) -> tuple[dict[str, Any], ...]:
    if value.derivation_version != GECKO_SWAP_COUNT_REDUCER:
        return ()
    return tuple({"field": name, "source_path": item.source_path,
                  "observed_at_utc": item.observed_at or source.captured_at_utc, "digest": field_digest(item)}
                 for name in ("buy_count_24h", "sell_count_24h") for item in (source.features[name],))


def _is_valid_source_value(source: SourceObservation, feature: str, *, positive: bool = False) -> bool:
    value = _source_value(source, feature)
    definition = FEATURE_REGISTRY[feature]
    return bool(
        value is not None
        and value.availability is Availability.VALUE
        and not validate_observation_value(definition, value)
        and (not positive or _is_positive(value.value))
    )


def _latest(sources: Iterable[SourceObservation]) -> SourceObservation | None:
    items = list(sources)
    return max(items, key=_source_sort_key) if items else None


def _feature_from_source(
    source: SourceObservation,
    feature: str,
    *,
    fused_at: datetime,
    availability: Availability | None = None,
    quality_prefix: str = "FUSED_SOURCE",
) -> FusedFeatureValue:
    raw = source.features[feature]
    source_time = raw.observed_at or source.captured_at_utc
    age = max(0.0, (fused_at - _parse_utc(source_time)).total_seconds())
    selected_availability = raw.availability if availability is None else availability
    selected_value = raw.value if selected_availability is Availability.VALUE else None
    source_status = raw.quality_status or raw.availability.value
    operands = _source_operands(source, raw) if selected_availability is Availability.VALUE else ()
    return FusedFeatureValue(
        selected_value,
        selected_availability,
        raw.unit or FEATURE_REGISTRY[feature].unit,
        source.source_identifier,
        source.observation_id,
        raw.source_path,
        source_time,
        age,
        f"{quality_prefix}:{source_status}",
        raw.derivation_version,
        field_digest(raw), source.available_at_utc or source.captured_at_utc,
        source_operands=operands,
    )


def _unknown_feature(feature: str, *, source: SourceObservation | None = None, fused_at: datetime | None = None,
                     quality_status: str = "FUSION_NO_ELIGIBLE_SOURCE") -> FusedFeatureValue:
    if source is None:
        return FusedFeatureValue(
            None, Availability.UNKNOWN, FEATURE_REGISTRY[feature].unit, None, None, None, None, None, quality_status,
        )
    return _feature_from_source(
        source,
        feature,
        fused_at=fused_at or _parse_utc(source.captured_at_utc),
        availability=Availability.UNKNOWN,
        quality_prefix=quality_status,
    )


def _unavailable_or_unknown(feature: str, sources: Iterable[SourceObservation], *, fused_at: datetime,
                            force_unknown: bool) -> FusedFeatureValue:
    latest = _latest(source for source in sources if feature in source.features)
    if latest is None:
        return _unknown_feature(feature)
    if force_unknown:
        return _unknown_feature(feature, source=latest, fused_at=fused_at, quality_status="FUSION_NO_VALID_POSITIVE")
    raw = latest.features[feature]
    availability = Availability.INVALID if raw.availability is Availability.INVALID else Availability.UNKNOWN
    return _feature_from_source(
        latest,
        feature,
        fused_at=fused_at,
        availability=availability,
        quality_prefix="FUSION_NO_VALID_VALUE",
    )


def _budgeted_sources(sources, check_budget):
    if check_budget is None:
        return sources

    def checked():
        for index, source in enumerate(sources):
            if index % 64 == 0:
                check_budget()
            yield source

    return checked()


def _select_latest_valid(feature: str, sources: Iterable[SourceObservation], *, fused_at: datetime,
                         max_age: float,
                         positive: bool = False, allowed_sources: frozenset[str] | None = None,
                         force_unknown_when_absent: bool = False,
                         legacy_token_info_polls: bool = False,
                         check_budget: Callable[[], None] | None = None) -> FusedFeatureValue:
    eligible_sources = [
        source for source in _budgeted_sources(sources, check_budget)
        if (allowed_sources is None or source.source_identifier in allowed_sources)
        and _is_valid_source_value(source, feature, positive=positive)
    ]
    def observed(source):
        return _parse_utc(source.features[feature].observed_at or source.captured_at_utc)

    # Collapse repeated successful state reads within each durable source stream.
    versions = []
    heads = {}
    ordered = sorted(eligible_sources, key=lambda row: (
        _parse_utc(row.available_at_utc or row.captured_at_utc), row.ingest_sequence or 0, _source_sort_key(row),
    ))
    for source in _budgeted_sources(ordered, check_budget):
        if observed(source) > _parse_utc(source.captured_at_utc):
            continue
        if _accept_field_version(source, feature, observed(source), heads, legacy_token_info_polls):
            versions.append(source)
    selected = max(
        (row for row in _budgeted_sources(versions, check_budget) if (fused_at - observed(row)).total_seconds() <= max_age),
        key=lambda row: (observed(row), SOURCE_PRIORITY.get(row.source_identifier, 0),
                         _parse_utc(row.captured_at_utc), row.ingest_sequence or 0, row.observation_id),
        default=None,
    )
    if selected is not None:
        return _feature_from_source(selected, feature, fused_at=fused_at)
    diagnostic_sources = [
        source for source in _budgeted_sources(sources, check_budget)
        if (allowed_sources is None or source.source_identifier in allowed_sources)
        and (fused_at - _parse_utc(source.captured_at_utc)).total_seconds() <= max_age
    ]
    return _unavailable_or_unknown(feature, diagnostic_sources, fused_at=fused_at, force_unknown=force_unknown_when_absent)


def _accept_field_version(source, feature, observed_at, heads, legacy_token_info_polls):
    # Legacy token/info watches sample each successful poll.
    if source.available_at_utc is None or (
        legacy_token_info_polls and source.source_identifier == TOKEN_INFO_SOURCE_IDENTIFIER
    ):
        return True
    stream_id = source.source_stream_id
    if stream_id is None and source.source_identifier == GECKO_POOL_SOURCE_IDENTIFIER:
        stream_id = source.observation_id
    stream = (source.source_identifier, stream_id)
    previous = heads.get(stream)
    value = source.features[feature]
    content = (field_digest(value), tuple(item["digest"] for item in _source_operands(source, value)))
    if previous is not None and (observed_at < previous[0] or content == previous[1]):
        return False
    heads[stream] = observed_at, content
    return True


def _field_selection_rules(feature):
    positive = feature in ("liquidity_usd", "price_usd", "market_cap_usd")
    allowed = VOLUME_1H_SOURCES if feature == "volume_1h_usd" else None
    force_unknown = feature in ("price_usd", "market_cap_usd")
    return positive, allowed, force_unknown


class LegacyFusionSourceWindow:
    """Reuse immutable field selection across anchors sharing a visibility prefix."""

    def __init__(self, sources: list[SourceObservation], check_budget: Callable[[], None]) -> None:
        self.identity, = {(source.chain, source.address) for source in _budgeted_sources(sources, check_budget)}
        self._ordered = sorted(_budgeted_sources(sources, check_budget), key=lambda source: (
            _parse_utc(source.available_at_utc or source.captured_at_utc),
            source.ingest_sequence or 0, _source_sort_key(source),
        ))
        self._available = [_parse_utc(source.available_at_utc or source.captured_at_utc) for source in self._ordered]
        self._capture_order = sorted(
            (_parse_utc(source.captured_at_utc), index) for index, source in enumerate(self._ordered)
        )
        self._max_capture = []
        self._trench_zero = []
        latest = None
        zero = False
        for index, source in enumerate(self._ordered):
            if index % 64 == 0:
                check_budget()
            captured = _parse_utc(source.captured_at_utc)
            latest = captured if latest is None else max(latest, captured)
            zero |= (source.source_identifier == TRENCHES_SOURCE_IDENTIFIER
                     and "liquidity_usd" in source.raw_zero_features)
            self._max_capture.append(latest)
            self._trench_zero.append(zero)
        self._fields = {name: self._prepare_field(name, check_budget) for name in FIELD_SELECTION_ORDER}

    def _prepare_field(self, name, check_budget):
        positive, allowed, _ = _field_selection_rules(name)
        heads = {}
        best = latest = None
        best_key = latest_key = None
        prefixes = []
        for index, source in enumerate(self._ordered):
            if index % 64 == 0:
                check_budget()
            if name in source.features and (allowed is None or source.source_identifier in allowed):
                key = _source_sort_key(source)
                if latest_key is None or key > latest_key:
                    latest, latest_key = source, key
                if _is_valid_source_value(source, name, positive=positive):
                    observed = _parse_utc(source.features[name].observed_at or source.captured_at_utc)
                    if observed <= key[0] and _accept_field_version(source, name, observed, heads, True):
                        selection_key = (observed, key[1], key[0], source.ingest_sequence or 0, key[2])
                        if best_key is None or selection_key > best_key:
                            best, best_key = source, selection_key
            prefixes.append((best, best_key[0] if best_key else None, latest))
        return prefixes

    def prefix(self, fused_at: datetime, cutoff: datetime) -> int | None:
        end = bisect_right(self._available, cutoff) - 1
        # Delayed anchors can see a prefix with captures later than the anchor.
        # Use the general two-cut selector for those anchors.
        return end if end >= 0 and self._max_capture[end] <= fused_at else None

    def select(self, name, end, fused_at, max_age):
        source, observed, latest = self._fields[name][end]
        if source is not None and (fused_at - observed).total_seconds() <= max_age:
            return _feature_from_source(source, name, fused_at=fused_at)
        if latest is not None and not (fused_at - _parse_utc(latest.captured_at_utc)).total_seconds() <= max_age:
            latest = None
        return _unavailable_or_unknown(
            name, () if latest is None else (latest,), fused_at=fused_at,
            force_unknown=_field_selection_rules(name)[2],
        )

    def contributors(self, end, fused_at, max_age):
        start = bisect_left(self._capture_order, -max_age, key=lambda entry: (entry[0] - fused_at).total_seconds())
        stop = bisect_right(self._capture_order, fused_at, key=lambda entry: entry[0])
        return {self._ordered[index].observation_id for _, index in self._capture_order[start:stop] if index <= end}

    def has_trench_zero(self, end):
        return self._trench_zero[end]


def _derived_fused_feature(name: str, value: ObservationValue, fused_at: datetime,
                           features: Mapping[str, FusedFeatureValue]) -> FusedFeatureValue:
    roles = DERIVED_OPERANDS[name] if value.availability is Availability.VALUE else ()
    inputs = [features[role] for role in roles]
    observed = min((item.source_observed_at for item in inputs), key=_parse_utc, default=None)
    available = max((item.source_available_at for item in inputs), key=_parse_utc, default=None)
    return FusedFeatureValue(
        value.value,
        value.availability,
        value.unit,
        DERIVED_FUSION_SOURCE_IDENTIFIER,
        None,
        value.source_path,
        observed,
        None if observed is None else (fused_at - _parse_utc(observed)).total_seconds(),
        "FUSED_DERIVATION:" + (value.quality_status or value.availability.value),
        value.derivation_version,
        field_digest(value) if inputs else None, available, roles,
    )


def _snapshot_id(chain: str, address: str, fused_at_utc: str, policy: FusionPolicyV1,
                 features: Mapping[str, FusedFeatureValue]) -> str:
    payload = {
        "chain": chain,
        "address": address,
        "fused_at_utc": fused_at_utc,
        "policy_hash": policy.policy_hash,
        "features": {
            name: {
                "value": value.value,
                "availability": value.availability.value,
                "source_observation_id": value.source_observation_id,
                "source_path": value.source_path,
                "source_observed_at": value.source_observed_at,
                "quality_status": value.quality_status,
                **({"source_digest": value.source_digest, "source_available_at": value.source_available_at,
                    "operands": value.operands, "source_operands": value.source_operands}
                   if value.source_digest is not None else {}),
            }
            for name, value in sorted(features.items())
        },
    }
    serialized = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False)
    return str(uuid5(NAMESPACE_URL, f"{FUSION_VERSION}|{serialized}"))


def fuse_observations(
    observations: Iterable[SourceObservation],
    *,
    fused_at_utc: str | datetime,
    policy: FusionPolicyV1 = FusionPolicyV1(),
    source_cutoff_utc: str | None = None,
    source_highwater: int | None = None,
    published_at_utc: str | None = None,
    legacy_token_info_polls: bool = False,
    legacy_window: LegacyFusionSourceWindow | None = None,
    check_budget: Callable[[], None] | None = None,
) -> FusedSnapshotCandidate:
    """Fuse a same-token, past-only source window into one canonical snapshot."""
    fused_at_text = _canonical_utc(fused_at_utc)
    fused_at = _parse_utc(fused_at_text)
    cutoff = _parse_utc(source_cutoff_utc) if source_cutoff_utc is not None else fused_at
    features: dict[str, FusedFeatureValue] = {}
    prefix = legacy_window.prefix(fused_at, cutoff) if legacy_window is not None else None
    supplied = None
    max_age = float(policy.max_source_age_seconds)
    if prefix is not None:
        chain, address = legacy_window.identity
        for name in FIELD_SELECTION_ORDER:
            features[name] = legacy_window.select(name, prefix, fused_at, max_age)
        contributors = legacy_window.contributors(prefix, fused_at, max_age)
        trench_zero = legacy_window.has_trench_zero(prefix)
    else:
        supplied = list(observations)
        if not supplied:
            raise ValueError("at least one source observation is required")
        identities = {(source.chain, source.address) for source in _budgeted_sources(supplied, check_budget)}
        if len(identities) != 1:
            raise ValueError("fusion requires observations from exactly one chain + address")
        chain, address = next(iter(identities))
        window_sources = [
            source for source in _budgeted_sources(supplied, check_budget)
            if _parse_utc(source.captured_at_utc) <= fused_at
            and _parse_utc(source.available_at_utc or source.captured_at_utc) <= cutoff
            and (source_highwater is None or source.ingest_sequence is None or source.ingest_sequence <= source_highwater)
        ]
        if not window_sources:
            raise ValueError("no source observations fall within the configured past-only window")
        for name in FIELD_SELECTION_ORDER:
            if check_budget is not None:
                check_budget()
            positive, allowed, force_unknown = _field_selection_rules(name)
            features[name] = _select_latest_valid(
                name, window_sources, fused_at=fused_at, max_age=max_age, positive=positive,
                allowed_sources=allowed, force_unknown_when_absent=force_unknown,
                legacy_token_info_polls=legacy_token_info_polls, check_budget=check_budget,
            )
        contributors = {source.observation_id for source in window_sources if
                        (fused_at - _parse_utc(source.captured_at_utc)).total_seconds() <= max_age}
        trench_zero = any(source.source_identifier == TRENCHES_SOURCE_IDENTIFIER
                          and "liquidity_usd" in source.raw_zero_features for source in window_sources)
    derived = derive_core_features({name: value.as_observation_value() for name, value in features.items()})
    features.update({name: _derived_fused_feature(name, value, fused_at, features) for name, value in derived.items()})
    # Keep the V1 wire representation for callers supplying only a single,
    # synchronous observation with no durable publication metadata.
    if (supplied is not None and len(supplied) == 1 and published_at_utc is None and source_cutoff_utc is None
            and supplied[0].available_at_utc is None and all(
                item.source_observed_at is None or _parse_utc(item.source_observed_at) == fused_at
                for item in features.values()
            )):
        features = {
            name: replace(item, source_digest=None, source_available_at=None, operands=(),
                          source_operands=(), source_observed_at=(derived[name].observed_at or fused_at_text) if name in derived
                          else item.source_observed_at, age_seconds=0.0 if name in derived else item.age_seconds)
            for name, item in features.items()
        }

    # Persist every in-window source examined by this policy, including an
    # INVALID trench value that was deliberately not selected.  That is the
    # minimum evidence needed to replay a negative selection decision exactly.
    contributors.update(feature.source_observation_id for feature in features.values() if feature.source_observation_id)
    available = None if published_at_utc is None and source_cutoff_utc is None else _canonical_utc(max(
        fused_at, cutoff, _parse_utc(published_at_utc) if published_at_utc is not None else cutoff,
    ))
    snapshot = CanonicalFusedSnapshotV1(
        identity=FusedIdentity(_snapshot_id(chain, address, fused_at_text, policy, features), chain, address),
        time=FusedTime(fused_at_text, available, source_cutoff_utc, source_highwater),
        features=features,
        provenance=FusedProvenance(
            fusion_version=FUSION_VERSION,
            fusion_policy_version=policy.policy_version,
            fusion_policy_hash=policy.policy_hash,
            max_source_age_seconds=float(policy.max_source_age_seconds),
            feature_contract_hash=FEATURE_CONTRACT_HASH,
            contributing_observation_ids=tuple(sorted(contributors)),
        ),
    )
    quality = evaluate_data_quality(snapshot.as_quality_observation())
    liquidity = features["liquidity_usd"]
    replaced = bool(
        liquidity.source_identifier == TOKEN_INFO_SOURCE_IDENTIFIER
        and liquidity.availability is Availability.VALUE
        and _is_positive(liquidity.value)
        and trench_zero
    )
    return FusedSnapshotCandidate(snapshot, quality, replaced)


def fuse_campaign(
    observations: Iterable[SourceObservation],
    *,
    policy: FusionPolicyV1 = FusionPolicyV1(),
) -> list[FusedSnapshotCandidate]:
    """Fuse every token-info anchor independently, never crossing identities."""
    by_identity: dict[tuple[str, str], list[SourceObservation]] = {}
    for source in observations:
        by_identity.setdefault((source.chain, source.address), []).append(source)
    candidates: list[FusedSnapshotCandidate] = []
    highwater = max((source.ingest_sequence for sources in by_identity.values() for source in sources
                     if source.ingest_sequence is not None), default=None)
    for group in by_identity.values():
        for anchor in sorted(group, key=_source_sort_key):
            if not is_fusion_anchor(anchor):
                continue
            candidates.append(fuse_observations(group, fused_at_utc=anchor.captured_at_utc, policy=policy,
                                                source_cutoff_utc=anchor.available_at_utc,
                                                source_highwater=highwater))
    return candidates


__all__ = [
    "DERIVED_FUSION_SOURCE_IDENTIFIER", "DIRECT_FEATURE_NAMES", "FUSION_POLICY_VERSION",
    "FUSION_SCHEMA_VERSION", "FUSION_SOURCE_IDENTIFIER", "FUSION_VERSION", "CanonicalFusedSnapshotV1",
    "FusedFeatureValue", "FusedIdentity", "FusedProvenance", "FusedSnapshotCandidate", "FusedTime",
    "FUSION_ANCHOR_SOURCE_IDENTIFIERS", "FusionPolicyV1",
    "GECKO_POOL_SOURCE_IDENTIFIER", "LATEST_VALID_FEATURE_NAMES", "SOURCE_PRIORITY",
    "SourceObservation", "TOKEN_INFO_SOURCE_IDENTIFIER",
    "TRENCHES_SOURCE_IDENTIFIER", "fuse_campaign", "fuse_observations",
    "is_fusion_anchor",
]
