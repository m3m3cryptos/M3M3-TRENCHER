"""Opt-in evidence identities and canonical decision content for shadow campaigns."""
from __future__ import annotations

from dataclasses import asdict, dataclass
from decimal import Decimal
from enum import StrEnum
from hashlib import sha256
import json
import re
from typing import Mapping

from m3m3.core.identity import canonical_chain
from m3m3.decision.signal_contract_v1 import canonical_digest, canonical_utc
from m3m3.ingestion.evm.wallet_v1 import evm_address


EVIDENCE_PROVENANCE_KEY = "evidence_provenance_version"
EVIDENCE_PROVENANCE_VERSION_V1 = "m3m3-evidence-provenance/v1"


def state_read_is_older(
    observed: str, position: int | None, watermark_time: str, watermark_position: int | None,
) -> bool:
    return observed < watermark_time or (
        position is not None and watermark_position is not None and position < watermark_position
    )


def evidence_provenance_version_v1(contract: Mapping[str, object]) -> str | None:
    """Select legacy only when the version key is absent."""
    if EVIDENCE_PROVENANCE_KEY not in contract:
        return None
    if contract[EVIDENCE_PROVENANCE_KEY] != EVIDENCE_PROVENANCE_VERSION_V1:
        raise ValueError("UNSUPPORTED_EVIDENCE_PROVENANCE_VERSION")
    return EVIDENCE_PROVENANCE_VERSION_V1


def require_legacy_evidence_reader_v1(contract: Mapping[str, object]) -> None:
    if evidence_provenance_version_v1(contract) is not None:
        raise ValueError("VERSIONED_EVIDENCE_PROVENANCE_RUNTIME_UNAVAILABLE")


def _text(value: str, name: str) -> None:
    if not isinstance(value, str) or not value or value != value.strip():
        raise ValueError(f"{name} must be a nonempty trimmed string")
    _unicode_scalar_text(value)


def _unicode_scalar_text(value: str) -> None:
    if re.search(r"[\ud800-\udfff]", value):
        raise ValueError("evidence strings require Unicode scalar values")


def _logical_name(value: str, name: str) -> None:
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]*", value):
        raise ValueError(f"{name} must be a logical identifier")


def _digest_text(value: str) -> None:
    if not isinstance(value, str) or not re.fullmatch("[0-9a-f]{64}", value):
        raise ValueError("expected a lowercase SHA-256 digest")


def _positive_version(value: int) -> None:
    if type(value) is not int or value < 1:
        raise ValueError("expected a positive integer version")


def _identity(kind: str, **fields: object) -> str:
    return canonical_digest({"version": EVIDENCE_PROVENANCE_VERSION_V1, "kind": kind, **fields})


@dataclass(frozen=True)
class SourceKeyV1:
    """Stable semantic stream identity. Authority and dataset are logical names."""

    chain: str
    network: str
    entity_scope: str
    entity_id: str
    authority: str
    dataset: str
    fact: str
    fact_version: int

    def __post_init__(self) -> None:
        for name in ("entity_scope", "authority", "dataset", "fact"):
            _logical_name(getattr(self, name), name)
        _text(self.entity_id, "entity_id")
        if not isinstance(self.chain, str) or not isinstance(self.network, str):
            raise ValueError("source chain and network must be strings")
        chain_name, separator, qualified_network = self.chain.strip().lower().partition(":")
        chain = canonical_chain(chain_name)
        network = self.network.strip().lower()
        _logical_name(network, "network")
        if separator and qualified_network != network:
            raise ValueError("source chain alias conflicts with network")
        object.__setattr__(self, "chain", "solana" if chain == "sol" else chain)
        object.__setattr__(self, "network", network)
        object.__setattr__(self, "entity_scope", self.entity_scope.lower())
        if chain in {"robinhood", "ethereum"} and (
            self.entity_scope in {"token", "creator", "wallet"} or self.entity_id.lower().startswith("0x")
        ):
            object.__setattr__(self, "entity_id", evm_address(self.entity_id))
        _positive_version(self.fact_version)

    @property
    def source_key(self) -> str:
        return _identity("source_key", scope=asdict(self))


def source_read_id_v1(source_key: SourceKeyV1, source_identity: str) -> str:
    """Lookup key for an immutable event/read, independent of the current head."""
    _text(source_identity, "source_identity")
    return _identity("source_read", source_key=source_key.source_key, source_identity=source_identity)


class EvidenceKindV1(StrEnum):
    STATE = "state"
    EVENT = "event"
    PROJECTION = "projection"


def _number(value: int | float | Decimal) -> str:
    """Encode a decimal coefficient and exponent without context rounding or expansion."""
    if type(value) not in (int, float, Decimal):
        raise ValueError("expected an evidence number")
    number = Decimal(str(value)) if isinstance(value, float) else Decimal(value)
    if not number.is_finite():
        raise ValueError("evidence numbers must be finite")
    sign, digits, exponent = number.as_tuple()
    if not number:
        return "0"
    coefficient = "".join(map(str, digits))
    trimmed = coefficient.rstrip("0")
    exponent += len(coefficient) - len(trimmed)
    return ("-" if sign else "") + trimmed + (f"e{exponent}" if exponent else "")


@dataclass(frozen=True)
class EvidenceQuantityV1:
    """A number in the fact schema's canonical unit, such as USD or count."""

    amount: int | float | Decimal
    unit: str

    def __post_init__(self) -> None:
        _number(self.amount)
        _text(self.unit, "unit")


def _json(value: object) -> str:
    if isinstance(value, str):
        _unicode_scalar_text(value)
    return json.dumps(value, ensure_ascii=True, separators=(",", ":"), allow_nan=False)


def _encode_value(value: object) -> str:
    if value is None or isinstance(value, (str, bool)):
        return _json(value)
    if isinstance(value, (int, float, Decimal)):
        return _number(value)
    if isinstance(value, EvidenceQuantityV1):
        return '{"$quantity":[' + _number(value.amount) + "," + _json(value.unit) + "]}"
    if isinstance(value, Mapping):
        if any(not isinstance(key, str) or key == "$quantity" for key in value):
            raise ValueError("evidence objects require string keys and reserve $quantity")
        return "{" + ",".join(_json(key) + ":" + _encode_value(value[key]) for key in sorted(value)) + "}"
    if isinstance(value, (list, tuple)):
        return "[" + ",".join(map(_encode_value, value)) + "]"
    raise ValueError(f"unsupported evidence content type: {type(value).__name__}")


@dataclass(frozen=True)
class EvidenceContentSchemaV1:
    """Per-fact encoding of allowlisted decision fields. Nested values are projections supplied by the caller."""

    kind: EvidenceKindV1
    fact: str
    fact_version: int
    fields: frozenset[str]

    def __post_init__(self) -> None:
        object.__setattr__(self, "kind", EvidenceKindV1(self.kind))
        fields = frozenset(self.fields)
        for field in fields:
            _text(field, "field")
        object.__setattr__(self, "fields", fields)
        _text(self.fact, "fact")
        _positive_version(self.fact_version)

    def encode(self, content: Mapping[str, object], *, event_id: str | None = None) -> bytes:
        if not isinstance(content, Mapping) or content.keys() - self.fields:
            raise ValueError("content contains fields outside the evidence schema")
        envelope = {
            "content": content, "fact": self.fact, "fact_version": self.fact_version,
            "kind": self.kind, "version": EVIDENCE_PROVENANCE_VERSION_V1,
        }
        if self.kind is EvidenceKindV1.EVENT:
            _text(event_id, "event_id")
            envelope["event_id"] = event_id
        elif event_id is not None:
            raise ValueError("event_id is only valid for event content")
        return _encode_value(envelope).encode("ascii")

    def digest(self, content: Mapping[str, object], *, event_id: str | None = None) -> str:
        return sha256(self.encode(content, event_id=event_id)).hexdigest()


@dataclass(frozen=True)
class EvidenceTimeV1:
    at_utc: str
    basis: str

    def __post_init__(self) -> None:
        object.__setattr__(self, "at_utc", canonical_utc(self.at_utc))
        _text(self.basis, "time basis")


@dataclass(frozen=True, order=True)
class EvidenceStreamV1:
    store: str
    stream: str

    def __post_init__(self) -> None:
        _text(self.store, "store")
        _text(self.stream, "stream")


@dataclass(frozen=True, order=True)
class EvidenceStreamPositionV1:
    stream: EvidenceStreamV1
    sequence: int

    def __post_init__(self) -> None:
        if not isinstance(self.stream, EvidenceStreamV1):
            raise ValueError("a position requires a stream")
        if type(self.sequence) is not int or self.sequence < 0:
            raise ValueError("sequence must be a nonnegative integer")


@dataclass(frozen=True)
class EvidenceBoundaryV1:
    time: EvidenceTimeV1
    prefix: tuple[EvidenceStreamPositionV1, ...]

    def __post_init__(self) -> None:
        prefix = tuple(self.prefix)
        if not isinstance(self.time, EvidenceTimeV1) or any(
            not isinstance(position, EvidenceStreamPositionV1) for position in prefix
        ):
            raise ValueError("a boundary requires a typed clock and stream positions")
        if len({position.stream for position in prefix}) != len(prefix):
            raise ValueError("one sequence per stream is required")
        object.__setattr__(self, "prefix", tuple(sorted(prefix)))


@dataclass(frozen=True)
class EvidenceInputReferenceV1:
    stream: EvidenceStreamV1
    record_id: str
    expected_digest: str
    role: str

    def __post_init__(self) -> None:
        if not isinstance(self.stream, EvidenceStreamV1):
            raise ValueError("an input reference requires a stream")
        _text(self.record_id, "record_id")
        _digest_text(self.expected_digest)
        _text(self.role, "input role")


def _immutable_inputs(inputs: tuple[EvidenceInputReferenceV1, ...]) -> tuple[EvidenceInputReferenceV1, ...]:
    result = tuple(inputs)
    if any(not isinstance(ref, EvidenceInputReferenceV1) for ref in result):
        raise ValueError("expected evidence input references")
    return result


@dataclass(frozen=True)
class EvidenceObservationV1:
    source_key: SourceKeyV1
    source_identity: str
    content_digest: str
    observed_at: EvidenceTimeV1
    predecessor_id: str | None = None
    # A Solana slot or EVM block where the underlying source supplies it.
    source_position: int | None = None
    commitment: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.source_key, SourceKeyV1) or not isinstance(self.observed_at, EvidenceTimeV1):
            raise ValueError("an accepted observation requires a source key and observation clock")
        _text(self.source_identity, "source_identity")
        _digest_text(self.content_digest)
        if self.predecessor_id is not None:
            _digest_text(self.predecessor_id)
        if self.source_position is not None and (type(self.source_position) is not int or self.source_position < 0):
            raise ValueError("source_position must be a nonnegative integer")
        if self.commitment is not None:
            _text(self.commitment, "commitment")

    @property
    def observation_id(self) -> str:
        return _identity("observation_id", record=asdict(self))

    @property
    def read_id(self) -> str:
        return source_read_id_v1(self.source_key, self.source_identity)


@dataclass(frozen=True)
class EvidenceHistoryV1:
    """An accepted observation in a stream with its publication and optional derivation cut."""

    stream: EvidenceStreamV1
    observation: EvidenceObservationV1
    available_at: EvidenceBoundaryV1
    evaluated_at: EvidenceBoundaryV1 | None = None
    producer_available_at: EvidenceBoundaryV1 | None = None
    predecessor_id: str | None = None
    inputs: tuple[EvidenceInputReferenceV1, ...] = ()
    encoded_payload_digest: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.stream, EvidenceStreamV1) or not isinstance(self.observation, EvidenceObservationV1):
            raise ValueError("history requires a stream and accepted observation")
        optional_cuts = (self.evaluated_at, self.producer_available_at)
        if not isinstance(self.available_at, EvidenceBoundaryV1) or any(
            cut is not None and not isinstance(cut, EvidenceBoundaryV1) for cut in optional_cuts
        ):
            raise ValueError("history requires typed boundaries")
        observed = self.observation.observed_at.at_utc
        available = self.available_at.time.at_utc
        if observed > available or any(
            cut is not None and not observed <= cut.time.at_utc <= available for cut in optional_cuts
        ):
            raise ValueError("history clocks are out of order")
        if self.predecessor_id is not None:
            _digest_text(self.predecessor_id)
        if self.encoded_payload_digest is not None:
            _digest_text(self.encoded_payload_digest)
        object.__setattr__(self, "inputs", _immutable_inputs(self.inputs))

    @property
    def history_id(self) -> str:
        return _identity("history_id", record=asdict(self))

    def reference(self, role: str) -> EvidenceInputReferenceV1:
        return EvidenceInputReferenceV1(self.stream, self.history_id, self.observation.content_digest, role)


@dataclass(frozen=True)
class DecisionInputSelectionV1:
    """A binding and its ordered inputs, including references used to explain unavailability."""

    binding: str
    inputs: tuple[EvidenceInputReferenceV1, ...] = ()
    unavailable_reason: str | None = None

    def __post_init__(self) -> None:
        _text(self.binding, "binding")
        object.__setattr__(self, "inputs", _immutable_inputs(self.inputs))
        if self.unavailable_reason is not None:
            _text(self.unavailable_reason, "unavailable_reason")
        elif not self.inputs:
            raise ValueError("a usable binding requires input references")


@dataclass(frozen=True)
class DecisionInputManifestV1:
    evaluation_id: str
    evaluated_at: EvidenceBoundaryV1
    selections: tuple[DecisionInputSelectionV1, ...]

    def __post_init__(self) -> None:
        _text(self.evaluation_id, "evaluation_id")
        selections = tuple(self.selections)
        if not isinstance(self.evaluated_at, EvidenceBoundaryV1) or any(
            not isinstance(selection, DecisionInputSelectionV1) for selection in selections
        ):
            raise ValueError("a decision manifest requires a typed boundary and input selections")
        if len({selection.binding for selection in selections}) != len(selections):
            raise ValueError("duplicate decision input binding")
        object.__setattr__(self, "selections", tuple(sorted(selections, key=lambda selection: selection.binding)))

    def to_dict(self) -> dict:
        return {EVIDENCE_PROVENANCE_KEY: EVIDENCE_PROVENANCE_VERSION_V1, **asdict(self)}

    @property
    def manifest_digest(self) -> str:
        return _identity("decision_input_manifest", record=self.to_dict())
