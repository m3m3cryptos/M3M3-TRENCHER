"""Artifact types for sealed shadow tranche series. No campaign runtime integration."""
from __future__ import annotations

from dataclasses import asdict, dataclass
import re
from typing import Literal

from m3m3.decision.signal_contract_v1 import canonical_digest, canonical_utc, parse_utc


def _sha256(value: str | None) -> None:
    if not isinstance(value, str) or re.fullmatch(r"[a-f0-9]{64}", value) is None:
        raise ValueError("tranche series requires a SHA-256 digest")


@dataclass(frozen=True)
class GapLimitsV1:
    target_seconds: int
    maximum_transition_seconds: int
    maximum_cumulative_seconds: int
    period_seconds: int
    approval_digest: str | None = None

    def __post_init__(self):
        if any(type(value) is not int or value < 0 for value in (
            self.target_seconds, self.maximum_transition_seconds,
            self.maximum_cumulative_seconds, self.period_seconds,
        )) or not (
            self.target_seconds <= self.maximum_transition_seconds <= self.maximum_cumulative_seconds
            <= self.period_seconds and self.period_seconds > 0
        ):
            raise ValueError("invalid series gap limits")
        if self.approval_digest is not None:
            _sha256(self.approval_digest)


@dataclass(frozen=True)
class TrancheSeriesManifestV1:
    series_id: str
    policy_digest: str
    profile_digests: tuple[tuple[str, str], ...]
    code_head: str
    source_schema_digest: str
    sources_digest: str
    criteria_digest: str
    gap_limits: GapLimitsV1 | None = None

    def __post_init__(self):
        if not self.series_id or re.fullmatch(r"[a-f0-9]{40}|[a-f0-9]{64}", self.code_head) is None:
            raise ValueError("invalid series identity")
        for value in (self.policy_digest, self.source_schema_digest, self.sources_digest, self.criteria_digest):
            _sha256(value)
        chains = [chain for chain, _ in self.profile_digests]
        if chains != sorted(set(chains)) or any(not chain for chain in chains):
            raise ValueError("profile digests require unique, sorted chain names")
        for _, digest in self.profile_digests:
            _sha256(digest)

    @property
    def digest(self):
        return canonical_digest({"schema_version": "m3m3-tranche-series/v1", **asdict(self)})


@dataclass(frozen=True)
class TrancheSealV1:
    series_digest: str
    ordinal: int
    campaign_id: str
    start_utc: str
    stop_utc: str
    previous_seal_digest: str | None
    status: Literal["CLOSED", "FAILED"]
    evidence_digest: str
    offline_match_digest: str | None = None
    failure_reason: str | None = None

    def __post_init__(self):
        if type(self.ordinal) is not int or self.ordinal < 1 or not self.campaign_id:
            raise ValueError("invalid tranche identity")
        if ((self.previous_seal_digest is None) != (self.ordinal == 1)
                or self.start_utc != canonical_utc(self.start_utc)
                or self.stop_utc != canonical_utc(self.stop_utc)
                or not 0 < (parse_utc(self.stop_utc) - parse_utc(self.start_utc)).total_seconds() <= 86400):
            raise ValueError("invalid tranche boundaries")
        _sha256(self.series_digest)
        _sha256(self.evidence_digest)
        if self.previous_seal_digest is not None:
            _sha256(self.previous_seal_digest)
        if self.status == "CLOSED" and self.failure_reason is None:
            _sha256(self.offline_match_digest)
        elif self.status != "FAILED" or not self.failure_reason or self.offline_match_digest is not None:
            raise ValueError("tranche requires offline MATCH evidence or a failure reason")

    @property
    def digest(self):
        return canonical_digest({"schema_version": "m3m3-tranche-seal/v1", **asdict(self)})


def validate_tranche_index_v1(manifest: TrancheSeriesManifestV1, seals: tuple[TrancheSealV1, ...]) -> None:
    """Check index structure. Publication must independently verify each evidence digest."""
    seen = set()
    prior = None
    manifest_digest = manifest.digest
    for ordinal, seal in enumerate(seals, 1):
        if (seal.series_digest != manifest_digest or seal.ordinal != ordinal
                or seal.campaign_id in seen or seal.previous_seal_digest != (prior.digest if prior else None)
                or (prior is not None and parse_utc(seal.start_utc) < parse_utc(prior.stop_utc))):
            raise ValueError("tranche index does not extend the series")
        seen.add(seal.campaign_id)
        prior = seal
