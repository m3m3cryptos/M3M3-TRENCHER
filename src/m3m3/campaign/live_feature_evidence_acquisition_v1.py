"""V6.8.8 bounded live feature-evidence acquisition and coverage hardening."""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import nullcontext
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import sqlite3
import time
from typing import Any, Callable, Mapping

from m3m3.capital_migration.engine import detect_migrations
from m3m3.decision.evidence_provenance_contract_v1 import EvidenceContentSchemaV1, EvidenceKindV1, EvidenceTimeV1, SourceKeyV1
from m3m3.decision.materializers.codecs_v1 import encode_signal_source_payload_v1
from m3m3.dev_reputation.memory_store_v1 import DeveloperMemoryStoreV1
from m3m3.dev_reputation.repository import reputation_members, summarize_reputation
from m3m3.events.feature_evidence_v1 import (
    CACHE_OBSERVATION_REUSED, COMPONENTS, LEGACY_HISTORY_REFERENCE,
    CandidateAcquisitionGateV1, FeatureEvidenceSnapshotV1, acquired_decision_values_v1, canonical_json, digest,
)
from m3m3.events.wallet_v1 import utc_timestamp
from m3m3.fusion.projection_v1 import FUSED_PROJECTION_VERSION, FusedProjectionV1, has_field_provenance_v1, project_fused_v1
from m3m3.ingestion.solana.token_evidence_v1 import SolanaRpcLeafV1, SolanaTokenEvidenceClientV1
from m3m3.ingestion.gmgn.evidence_provider_v1 import (
    GMGNComponentEvidenceV1, GMGNEvidenceProviderV1,
)
from m3m3.providers import ProviderError
from m3m3.providers.acquisition_limit import AcquisitionLimit
from m3m3.storage.evidence_provenance_comparison_v1 import (
    DEFAULT_MINIMUM_FREE_DISK_BYTES, AcquiredProvenanceV1, attempt_comparison_v1, comparison_enabled_v1,
    publish_acquired_comparison_v1, publish_solana_rpc_history_v1,
)
from m3m3.storage.feature_evidence_v1 import FeatureEvidenceStoreV1
from m3m3.storage.fused_v1 import fused_snapshot_from_payload
from m3m3.storage.evidence_provenance_v1 import ACQUIRED_FIELD_REDUCER, EvidenceWriteV1
from m3m3.storage.local_evidence_v1 import (
    lineage_metrics, migration_metrics, pinned_local_read, stored_migration_payload, wallet_event_metrics,
    wallet_window_members, wallet_window_start,
)
from m3m3.storage.signal_source_history_v1 import SignalSourceHistoryStoreV1


COMPONENT_PRIORITIES = {
    "activity": "CHEAP", "security": "CHEAP", "wallet": "CHEAP",
    "developer": "MEDIUM", "lineage": "MEDIUM",
    "holder": "EXPENSIVE", "migration": "EXPENSIVE",
}
RPC_COMPONENTS = frozenset({"holder", "security", "developer"})
UNSAFE_REASONS = frozenset({"POST_T_UNSAFE", "NOT_SAFE_FOR_DECISION_AT_T"})


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


@dataclass(frozen=True)
class EvidenceCandidateV1:
    chain: str
    network: str
    token_address: str
    observed_at_utc: str
    source_identity: str
    source_digest: str
    activity_metrics: Mapping[str, Any]
    activity_projection: FusedProjectionV1 | None = None
    available_at_utc: str | None = None


@dataclass(frozen=True)
class AcquiredComponentV1:
    payload: Any | None
    normalized_values: Mapping[str, Any]
    availability: str
    quality: float
    source: str
    provider: str
    raw_references: tuple[str, ...] = ()
    reason_codes: tuple[str, ...] = ()
    observed_at_utc: str | None = None
    source_cutoff_utc: str | None = None
    from_cache: bool = False
    provenance: AcquiredProvenanceV1 | None = None
    rpc_inputs: tuple[SolanaRpcLeafV1, ...] = ()
    gmgn_fields: tuple[str, ...] = ()
    gmgn_endpoint: str | None = None
    gmgn_observed: str | None = None
    gmgn_accessed: str | None = None
    gmgn_fact: Mapping[str, Any] | None = None
    primary: AcquiredComponentV1 | None = None
    fused_projection: FusedProjectionV1 | None = None


class LiveFeatureEvidenceAcquirerV1:
    def __init__(
        self, *, evidence_store: FeatureEvidenceStoreV1,
        source_history_store: SignalSourceHistoryStoreV1,
        solana_rpc: SolanaTokenEvidenceClientV1 | None = None,
        gmgn: GMGNEvidenceProviderV1 | None = None,
        intelligence_db: str | Path | None = None,
        developer_memory: DeveloperMemoryStoreV1 | None = None,
        gate: CandidateAcquisitionGateV1 | None = None,
        max_concurrency: int = 2, clock: Callable[[], str] = utc_now,
        gmgn_cycle_seconds: float | None = None,
        cancelled: Callable[[], bool] | None = None,
        minimum_free_disk_bytes: int = DEFAULT_MINIMUM_FREE_DISK_BYTES,
        strict_evidence: bool = False,
    ) -> None:
        if type(max_concurrency) is not int or not 1 <= max_concurrency <= 8:
            raise ValueError("evidence acquisition concurrency must be 1..8")
        self.evidence_store = evidence_store
        self.source_history_store = source_history_store
        self.solana_rpc = solana_rpc
        self.gmgn = gmgn
        self.acquisition_cycle_seconds = gmgn_cycle_seconds
        self.cancelled = cancelled
        self.minimum_free_disk_bytes = minimum_free_disk_bytes
        self.strict_evidence = strict_evidence
        self.intelligence_db = Path(intelligence_db).resolve() if intelligence_db else None
        self.developer_memory = developer_memory
        self.gate = gate or CandidateAcquisitionGateV1()
        self.max_concurrency = max_concurrency
        self.clock = clock
        self.scheduler_stats = {
            "queued": 0, "selected": 0, "suppressed_queue_limit": 0,
            "suppressed_stale_candidate": 0, "suppressed_ineligible": 0,
        }

    @property
    def developer_history_db(self) -> Path | None:
        """Campaign prospective memory when present, else the read-only intelligence DB."""
        memory = getattr(self, "developer_memory", None)
        if memory is not None:
            return memory.path.resolve()
        return getattr(self, "intelligence_db", None)

    @staticmethod
    def _gmgn_component(value: GMGNComponentEvidenceV1) -> AcquiredComponentV1:
        payload = {key: field for key, field in (value.payload or {}).items() if field is not None}
        values = {key: field for key, field in value.normalized_values.items()
                  if key not in (value.payload or {}) or key in payload}
        relation = value.normalized_values.get("relation_observed_at_utc")
        observed = relation or value.observed_at_utc
        return AcquiredComponentV1(
            payload or None, values, value.availability, value.quality,
            "gmgn_optional_read_only", "gmgn", value.raw_references,
            value.reason_codes, observed, value.source_cutoff_utc, from_cache=value.from_cache,
            gmgn_fields=tuple(payload),
            gmgn_endpoint=value.endpoint_families[0], gmgn_observed=observed,
            gmgn_accessed=value.source_cutoff_utc,
            gmgn_fact=({"source_wallet": value.normalized_values["source_wallet"], "observed_at": relation}
                       if relation else None),
        )

    @staticmethod
    def _merge_optional(
        primary: AcquiredComponentV1 | None, optional: AcquiredComponentV1,
    ) -> AcquiredComponentV1:
        """Merge optional facts without replacing a healthy primary provider."""
        if primary is None or primary.availability in {"MISSING", "DEGRADED"}:
            if optional.from_cache or optional.availability in {"AVAILABLE", "PARTIAL"}:
                return optional
            return primary or optional
        if optional.from_cache:
            # Cached optional facts cannot become part of a new primary observation.
            return primary
        if primary.from_cache and not primary.rpc_inputs and primary.observed_at_utc is not None and (
            optional.observed_at_utc is None
            or utc_timestamp(optional.observed_at_utc) > primary.observed_at_utc
            or (optional.source_cutoff_utc is not None
                and utc_timestamp(optional.source_cutoff_utc) > primary.observed_at_utc)
        ):
            # A cached primary needs a verifiable input clock for a newer supplement.
            return primary
        values = dict(primary.normalized_values)
        safe = (optional.availability in {"PARTIAL", "AVAILABLE"}
                and not UNSAFE_REASONS.intersection(optional.reason_codes))
        disagreements: dict[str, dict[str, Any]] = {}
        for key, value in optional.normalized_values.items():
            if key in values and values[key] is not None and values[key] != value and key != "gmgn_provenance":
                disagreements[key] = {"primary": values[key], "gmgn": value}
            if key.startswith("gmgn_") or key == "provider_reported_history":
                values.setdefault(key, value)
        if disagreements:
            values["provider_disagreements"] = disagreements
        payload = primary.payload
        if payload is None and safe and optional.payload is not None:
            return optional
        supplemental = {}
        if safe and isinstance(payload, Mapping) and isinstance(optional.payload, Mapping):
            supplemental = {key: value for key, value in optional.payload.items()
                            if value is not None and payload.get(key) is None
                            and (optional.gmgn_fact is None or key not in optional.gmgn_fact
                                 and key != "relation_observed_at_utc")}
        if optional.gmgn_fact is not None:
            values["gmgn_funding_relation"] = optional.gmgn_fact
        context = replace(primary, normalized_values=values,
                          raw_references=tuple(sorted(set(primary.raw_references + optional.raw_references))),
                          reason_codes=primary.reason_codes + (("PROVIDER_DISAGREEMENT",) if disagreements else ()))
        if not supplemental:
            return context
        clocks = tuple(map(utc_timestamp, filter(None, (primary.observed_at_utc, optional.observed_at_utc))))
        cutoffs = tuple(map(utc_timestamp, filter(None, (primary.source_cutoff_utc, optional.source_cutoff_utc))))
        return replace(
            context, payload={**payload, **supplemental}, normalized_values={**values, **supplemental},
            source=f"{primary.source}+gmgn_optional_read_only", provider=f"{primary.provider}+gmgn",
            observed_at_utc=min(clocks, default=None), source_cutoff_utc=max(cutoffs, default=None),
            gmgn_fields=tuple(key for key in optional.gmgn_fields if key in supplemental),
            gmgn_endpoint=optional.gmgn_endpoint, gmgn_observed=optional.gmgn_observed,
            gmgn_accessed=optional.gmgn_accessed, gmgn_fact=optional.gmgn_fact,
            primary=context,
        )

    def _bind_gmgn_fields(self, candidate, acquired):
        leaves = []
        for key in sorted(acquired.gmgn_fields):
            source = SourceKeyV1(candidate.chain, candidate.network, "token", candidate.token_address,
                                 "gmgn", acquired.gmgn_endpoint.replace("/", "_"), key, 1)
            content = {"value": acquired.payload[key]}
            if acquired.gmgn_fact is not None:
                content["relation"] = dict(acquired.gmgn_fact)
            leaves.append((source, content))
        if not leaves:
            return acquired
        observed = utc_timestamp(acquired.gmgn_observed)
        accessed = utc_timestamp(acquired.gmgn_accessed)
        decisions = self.source_history_store.accept_gmgn_fields([
            (source.source_key, canonical_json(content), observed, accessed, digest([observed, accessed, content]))
            for source, content in leaves
        ])
        rejected = {source.fact for (source, _), accepted in zip(leaves, decisions, strict=True) if accepted is None}
        if rejected:
            if len(rejected) == len(leaves):
                if acquired.primary is not None:
                    return acquired.primary
                return self._degraded(acquired, "GMGN_FIELD_SUPERSEDED", accessed)
            primary_values = acquired.primary.normalized_values if acquired.primary is not None else {}
            primary_payload = acquired.primary.payload if acquired.primary is not None else {}
            acquired = replace(
                acquired,
                payload={**{key: value for key, value in acquired.payload.items() if key not in rejected},
                         **{key: primary_payload[key] for key in rejected if key in primary_payload}},
                normalized_values={**{key: value for key, value in acquired.normalized_values.items() if key not in rejected},
                                   **{key: primary_values[key] for key in rejected if key in primary_values}},
            )
        provenance = acquired.provenance or AcquiredProvenanceV1("acquired_fields/v1", ())
        operands = list(provenance.inputs)
        accepted = [sample for sample in decisions if sample is not None]
        for (source, content), (when, capture, identity) in zip(
            (leaf for leaf in leaves if leaf[0].fact not in rejected), accepted, strict=True,
        ):
            operands.append((source.fact, EvidenceWriteV1(
                source, identity,
                EvidenceContentSchemaV1(EvidenceKindV1.EVENT, source.fact, 1, frozenset(content)),
                content, EvidenceTimeV1(when, "source_event" if "relation" in content else "response_capture"),
                EvidenceTimeV1(capture, "response_capture"),
                encoded_payload=canonical_json({**content, "captured_at": capture}).encode("ascii"),
            )))
        times = [when for when, _, _ in accepted]
        if acquired.primary is not None and acquired.primary.observed_at_utc is not None:
            times.append(utc_timestamp(acquired.primary.observed_at_utc))
        return replace(acquired, observed_at_utc=min(times), provenance=replace(provenance, inputs=tuple(operands)),
                       raw_references=acquired.raw_references + tuple(identity for _, _, identity in accepted))

    def _snapshot(
        self, *, candidate: EvidenceCandidateV1, component: str,
        acquisition_id: str, source_identity: str, evaluated_at: str,
        observed_at: str, materialized_at: str, cutoff: str,
        acquired: AcquiredComponentV1,
    ) -> FeatureEvidenceSnapshotV1:
        return FeatureEvidenceSnapshotV1(
            component_name=component, chain=candidate.chain, network=candidate.network,
            token_address=candidate.token_address, evaluated_at_utc=evaluated_at,
            observed_at_utc=observed_at, materialized_at_utc=materialized_at,
            source_cutoff_utc=cutoff, source=acquired.source,
            provider=acquired.provider, source_identity=source_identity,
            availability=acquired.availability, quality=acquired.quality,
            normalized_feature_values=acquired.normalized_values,
            raw_evidence_references=acquired.raw_references,
            reason_codes=acquired.reason_codes, acquisition_id=acquisition_id,
        )

    @staticmethod
    def _activity(candidate: EvidenceCandidateV1, *, strict_evidence: bool = False) -> AcquiredComponentV1:
        values = {key: value for key, value in candidate.activity_metrics.items() if value is not None}
        required = {"buy_count_24h", "sell_count_24h", "volume_24h_usd"}
        if not values:
            return AcquiredComponentV1(
                None, {}, "MISSING", 0.0, "canonical_fused_snapshot", "local",
                reason_codes=("ACTIVITY_EVIDENCE_NOT_CAPTURED",),
            )
        complete = required <= set(values)
        projection = candidate.activity_projection
        provenance = None
        if projection is not None and (strict_evidence or comparison_enabled_v1()):
            operands = []
            for name, reference in projection.references.items():
                source = SourceKeyV1(candidate.chain, candidate.network, "token", candidate.token_address,
                                     "m3m3", "fused_activity_input", name, 1)
                content = {"value": values[name], "reference": reference}
                observed = EvidenceTimeV1(reference["observed_at_utc"], "normalized_source")
                schema = EvidenceContentSchemaV1(EvidenceKindV1.EVENT, name, 1, frozenset(content))
                operands.append((name, EvidenceWriteV1(source, digest(reference), schema, content, observed, observed)))
            provenance = AcquiredProvenanceV1("fields/v1", tuple(operands))
        return AcquiredComponentV1(
            values, values, "PARTIAL",
            0.6 if complete else 0.4,
            "canonical_fused_activity_metrics" if projection is not None else "canonical_fused_snapshot", "local",
            raw_references=(candidate.source_identity,),
            reason_codes=(("ACTIVITY_OVERLAPS_MARKET_SOURCE",) if complete else ("ACTIVITY_EVIDENCE_INCOMPLETE",)),
            observed_at_utc=candidate.observed_at_utc if projection is None else projection.observed_at_utc,
            provenance=provenance,
            fused_projection=projection,
        )

    def _developer_history(
        self, candidate: EvidenceCandidateV1, identity: Mapping[str, Any], *, cutoff: str, pinned=None,
        defer_intelligence: bool = False,
    ) -> tuple[dict[str, Any], AcquiredProvenanceV1 | None]:
        base = {
            "chain": candidate.chain, "address": str(identity["address"]),
            "creator_identity": str(identity["address"]),
            "creator_identity_type": identity.get("creator_identity_type"),
            "token_count": 0, "labeled_count": 0,
            "rug_rate": None, "failure_rate": None, "success_rate": None,
            "outcomes": {}, "reputation_coverage": 0.0,
        }
        path = self.developer_history_db
        memory = getattr(self, "developer_memory", None)
        if pinned is None and (path is None or not path.is_file() or (defer_intelligence and memory is None)):
            return base, None
        cutoff = utc_timestamp(cutoff)
        read = nullcontext(pinned) if pinned is not None else pinned_local_read(path)
        with read as (connection, prefix):
            if not _has_tables(connection, "dev_entities", "dev_tokens", "tokens"):
                return base, None
            cohorts = [reputation_members(
                connection, chain=alias, address=str(identity["address"]),
                evaluated_at=cutoff, exclude_token_address=candidate.token_address,
            ) for alias in _chain_aliases(candidate.chain)]
        members = next((rows for rows in cohorts if rows), [])
        chain = members[0]["chain"] if members else _chain_aliases(candidate.chain)[0]
        value = summarize_reputation(chain, base["address"], [
            row["label"]["outcome"] if row["label"] else "UNKNOWN" for row in members
        ])
        value["reputation_coverage"] = value["labeled_count"] / value["token_count"] if members else 0.0
        store = "developer_memory" if pinned is None and memory is not None else "intelligence"
        operands = [_reputation_operand(candidate, members, value, dataset=store)] if members else []
        provenance = _local_provenance(cutoff, prefix, operands, store=store,
                                       empty_cohort_chain=chain if not members else None)
        return {**base, **value}, provenance

    def _with_developer_history(self, candidate, acquired, *, cutoff, pinned=None):
        if (acquired is None or acquired.source != "solana_metadata_creator_at_t"
                or acquired.payload is None or acquired.observed_at_utc is None):
            return acquired
        values, provenance = self._developer_history(
            candidate, acquired.payload, cutoff=cutoff, pinned=pinned, defer_intelligence=True,
        )
        observed = utc_timestamp(acquired.observed_at_utc)
        if provenance is not None and provenance.inputs:
            observed = min(observed, provenance.inputs[0][1].observed.at_utc)
        return replace(acquired, payload=values, normalized_values=values, provenance=provenance,
                       observed_at_utc=observed,
                       source_cutoff_utc=cutoff if provenance is not None else acquired.source_cutoff_utc)

    def _rpc_components(
        self, candidate: EvidenceCandidateV1, limit: AcquisitionLimit | None = None,
        components: frozenset[str] = RPC_COMPONENTS,
    ) -> dict[str, AcquiredComponentV1]:
        if candidate.chain != "solana":
            reason = ("CHAIN_SPECIFIC_PROVIDER_UNAVAILABLE",)
            return {
                name: AcquiredComponentV1(None, {}, "MISSING", 0.0, "chain_specific_rpc", "disabled", reason_codes=reason)
                for name in components
            }
        if self.solana_rpc is None:
            reason = ("SOLANA_RPC_ACQUISITION_DISABLED",)
            return {
                name: AcquiredComponentV1(None, {}, "MISSING", 0.0, "solana_rpc", "disabled", reason_codes=reason)
                for name in components
            }
        observed = self.clock()
        output: dict[str, AcquiredComponentV1] = {}

        def check_limit() -> None:
            if limit is not None:
                limit.remaining("solana_rpc", time.monotonic)

        def with_provenance(acquired: AcquiredComponentV1, values: Mapping[str, Any]) -> AcquiredComponentV1:
            reasons = acquired.reason_codes
            if values.get("evidence_freshness") == "STALE":
                reasons += ("STALE_BUT_VALID_CACHE",)
            failure = values.get("provider_reason_code")
            if failure is not None and acquired.availability != "DEGRADED":
                acquired = replace(acquired, payload=None, availability="DEGRADED", quality=0.0)
                reasons += (failure,)
            return replace(
                acquired, reason_codes=reasons, observed_at_utc=values.get("observed_at_utc", observed),
                from_cache=values.get("evidence_source", "").startswith("CACHE_"),
                rpc_inputs=getattr(values, "inputs", ()),
            )

        options = {"limit": limit} if limit is not None else {}
        if "security" in components:
            try:
                check_limit()
                security_values = self.solana_rpc.acquire_security(candidate.token_address, **options)
                stale = security_values.get("evidence_freshness") == "STALE"
                output["security"] = with_provenance(AcquiredComponentV1(
                    security_values, security_values, "PARTIAL" if stale else "AVAILABLE",
                    0.7 if stale else 0.9,
                    "solana_rpc_mint_account", "solana_rpc",
                    (digest({"operation": "getAccountInfo", "value": security_values}),),
                    () if stale else ("SOLANA_MINT_ACCOUNT_CHECKS",),
                ), security_values)
            except ProviderError as exc:
                output["security"] = AcquiredComponentV1(
                    None, {}, "DEGRADED", 0.0, "solana_rpc_mint_account",
                    "solana_rpc", reason_codes=(f"PROVIDER_{exc.kind}",),
                )
        # MEDIUM creator lookup precedes EXPENSIVE holder enrichment.  Each
        # component is isolated so an upstream failure cannot erase a healthy
        # security result or prevent later fail-soft evidence.
        if "developer" in components:
            if not hasattr(self.solana_rpc, "acquire_creator_identity"):
                output["developer"] = AcquiredComponentV1(
                    None, {}, "MISSING", 0.0, "solana_metadata_account", "solana_rpc",
                    reason_codes=("CREATOR_LOOKUP_UNSUPPORTED",),
                )
            else:
                try:
                    check_limit()
                    identity = self.solana_rpc.acquire_creator_identity(candidate.token_address, **options)
                    if identity is None:
                        output["developer"] = AcquiredComponentV1(
                            None, {}, "MISSING", 0.0, "solana_metadata_account", "solana_rpc",
                            reason_codes=("CREATOR_IDENTITY_NOT_FOUND",),
                        )
                    else:
                        developer = with_provenance(AcquiredComponentV1(
                            identity, identity, "PARTIAL", 0.55,
                            "solana_metadata_creator_at_t", "solana_rpc",
                            (digest({"operation": "getAccountInfo:metadata", "value": identity}),),
                            ("CREATOR_IDENTITY_AVAILABLE", "DEVELOPER_REPUTATION_PARTIAL"),
                            source_cutoff_utc=identity.get("observed_at_utc", observed),
                        ), identity)
                        output["developer"] = self._with_developer_history(candidate, developer, cutoff=observed)
                except ProviderError as exc:
                    output["developer"] = AcquiredComponentV1(
                        None, {}, "DEGRADED", 0.0, "solana_metadata_account", "solana_rpc",
                        reason_codes=(f"PROVIDER_{exc.kind}",),
                    )
        if "holder" in components:
            try:
                check_limit()
                holder_values = self.solana_rpc.acquire_holder(candidate.token_address, **options)
                level = int(holder_values.get("evidence_level", 2))
                stale = holder_values.get("evidence_freshness") == "STALE"
                if level <= 0:
                    availability, quality = "DEGRADED", 0.2
                    reasons = ("HOLDER_LEVEL_0_ABSENT", str(holder_values.get(
                        "provider_reason_code", "HOLDER_CONCENTRATION_UNAVAILABLE")))
                elif level == 1:
                    availability, quality = "PARTIAL", 0.5
                    reasons = ("HOLDER_LEVEL_1_COUNT_ONLY",)
                else:
                    availability, quality = ("PARTIAL", 0.6) if stale else ("AVAILABLE", 0.8)
                    reasons = ("HOLDER_LEVEL_2_CONCENTRATION",)
                output["holder"] = with_provenance(AcquiredComponentV1(
                    holder_values if availability != "DEGRADED" else None,
                    holder_values, availability, quality, "solana_rpc_largest_accounts",
                    "solana_rpc",
                    (digest({"operations": ["getTokenSupply", "getTokenLargestAccounts"], "value": holder_values}),),
                    reasons,
                ), holder_values)
            except ProviderError as exc:
                output["holder"] = AcquiredComponentV1(
                    None, {}, "DEGRADED", 0.0, "solana_rpc_largest_accounts",
                    "solana_rpc", reason_codes=(f"PROVIDER_{exc.kind}",),
                )
        return output

    def _acquisition_id(self, candidate: EvidenceCandidateV1) -> str:
        return digest({
            "policy": self.gate.policy_digest, "chain": candidate.chain,
            "network": candidate.network, "token": candidate.token_address,
            "source": candidate.source_identity, "source_digest": candidate.source_digest,
        })

    @staticmethod
    def _degraded(acquired: AcquiredComponentV1, reason: str, finished: str) -> AcquiredComponentV1:
        return replace(
            acquired, payload=None, availability="DEGRADED", quality=0.0,
            reason_codes=acquired.reason_codes + (reason,),
            observed_at_utc=min(acquired.observed_at_utc or finished, finished),
            source_cutoff_utc=min(acquired.source_cutoff_utc or acquired.observed_at_utc or finished, finished),
        )

    def _record_rpc_comparison(self, snapshot: FeatureEvidenceSnapshotV1, acquired: AcquiredComponentV1) -> None:
        scope = SourceKeyV1(snapshot.chain, snapshot.network, "token", snapshot.token_address,
                            "m3m3", "acquired", snapshot.component_name, 1)
        values = (acquired_decision_values_v1(acquired.source, acquired.normalized_values)
                  if acquired.provider == "solana_rpc" else None)
        publish_solana_rpc_history_v1(
            self.evidence_store.path, scope, values, acquired.rpc_inputs,
            snapshot.evaluated_at_utc, plan_id=snapshot.acquisition_id, snapshot_id=snapshot.snapshot_id,
            minimum_free_disk_bytes=self.minimum_free_disk_bytes, strict=self.strict_evidence,
        )

    def acquire_candidate(
        self, candidate: EvidenceCandidateV1, *,
        component_inputs: Mapping[str, AcquiredComponentV1] | None = None,
        queue_ordinal: int = 0, trigger_reason: str = "MARKET_ACTIVITY_CANDIDATE",
        limit: AcquisitionLimit | None = None,
    ) -> tuple[FeatureEvidenceSnapshotV1, ...]:
        start = self.clock()
        if candidate.available_at_utc is not None and utc_timestamp(candidate.available_at_utc) > utc_timestamp(start):
            return ()
        acquisition_id = self._acquisition_id(candidate)
        existing = self.evidence_store.snapshots_for_acquisition(acquisition_id)
        existing_finals = {row.component_name: row for row in existing if row.availability != "PENDING"}
        if existing_finals.keys() == COMPONENTS:
            return tuple(existing_finals[name] for name in sorted(COMPONENTS))
        plan = {
            "schema_version": "m3m3-feature-evidence-acquisition-plan/v1",
            "candidate": {
                "chain": candidate.chain, "network": candidate.network,
                "token_address": candidate.token_address,
                "source_identity": candidate.source_identity,
                "source_digest": candidate.source_digest,
            },
            "component_priority": dict(sorted(COMPONENT_PRIORITIES.items())),
            "trigger_reason": trigger_reason,
        }
        self.evidence_store.append_plan(
            acquisition_id=acquisition_id, created_at_utc=start,
            trigger_reason=trigger_reason, queue_ordinal=queue_ordinal,
            policy_digest=self.gate.policy_digest, plan=plan,
        )
        existing_components = {row.component_name for row in existing}
        for component in sorted(COMPONENTS):
            if component in existing_components:
                continue
            pending = AcquiredComponentV1(
                None, {}, "PENDING", 0.0, "live_feature_acquisition", "scheduler",
                reason_codes=("ACQUISITION_PENDING",),
            )
            self.evidence_store.append(self._snapshot(
                candidate=candidate, component=component, acquisition_id=acquisition_id,
                source_identity=f"{acquisition_id}:{component}:pending",
                evaluated_at=start, observed_at=start, materialized_at=start,
                cutoff=start, acquired=pending,
            ))

        read = pinned_local_read(self.intelligence_db) if self.intelligence_db else nullcontext(None)
        values: dict[str, AcquiredComponentV1] = {"activity": self._activity(candidate, strict_evidence=self.strict_evidence)}
        with read as pinned:
            supplied = dict(component_inputs or {})
            supplied.update(load_local_component_inputs_v1(
                self.intelligence_db, candidate, evaluated_at_utc=start, _pinned=pinned,
            ) if pinned is not None else {})
            missing_rpc = RPC_COMPONENTS - supplied.keys() - existing_finals.keys()
            if pinned is not None and self.developer_memory is None:
                if "developer" in missing_rpc:
                    supplied.update(self._rpc_components(candidate, limit, missing_rpc))
                    missing_rpc = frozenset()
                if "developer" in supplied:
                    supplied["developer"] = self._with_developer_history(
                        candidate, supplied["developer"], cutoff=start, pinned=pinned,
                    )
        if missing_rpc:
            values.update(self._rpc_components(candidate, limit, missing_rpc))
        values.update(supplied)
        # Captured before optional enrichment: only the at-T RPC creator is
        # recorded, never a provider-reported identity.
        rpc_developer = values.get("developer")
        enrichment = None
        if self.gmgn is not None and (
            limit is None or (
                (limit.cancelled is None or not limit.cancelled())
                and (limit.deadline is None or time.monotonic() < limit.deadline)
            )
        ):
            enrichment = self.gmgn.acquire(
                chain=candidate.chain, address=candidate.token_address,
                evaluated_at_utc=self.clock(),
                **({"deadline_monotonic": limit.deadline} if limit and limit.deadline is not None else {}),
                **({"cancelled": limit.cancelled} if limit and limit.cancelled is not None else {}),
            )
        finished = utc_timestamp(self.clock())
        wallet = values.pop("wallet", None)
        wallet = _wallet_at_evaluation(candidate, wallet, finished)
        if wallet is not None:
            values["wallet"] = wallet
        if enrichment is not None:
            for component, value in enrichment.components.items():
                optional = self._gmgn_component(value)
                clocks = tuple(map(utc_timestamp, filter(None, (optional.observed_at_utc, optional.source_cutoff_utc))))
                if clocks and max(clocks) > finished:
                    optional = self._degraded(optional, "GMGN_RESPONSE_AFTER_CUT", finished)
                elif optional.payload is not None and len(clocks) != 2:
                    optional = self._degraded(optional, "GMGN_FIELD_TIME_UNAVAILABLE", finished)
                values[component] = self._merge_optional(values.get(component), optional)
        for component in COMPONENTS - set(values):
            values[component] = AcquiredComponentV1(
                None, {}, "MISSING", 0.0, "local_evidence_store", "local",
                reason_codes=(f"{component.upper()}_EVIDENCE_NOT_CAPTURED",),
            )
        result = []
        for component in sorted(COMPONENTS):
            if component in existing_finals:
                result.append(existing_finals[component])
                continue
            acquired = values[component]
            if acquired.from_cache:
                acquired = replace(acquired, reason_codes=acquired.reason_codes + (CACHE_OBSERVATION_REUSED,))
            if (
                acquired.availability in {"AVAILABLE", "PARTIAL"}
                and acquired.payload is None
                and not (UNSAFE_REASONS & set(acquired.reason_codes))
            ):
                acquired = replace(
                    acquired, availability="MISSING",
                    reason_codes=acquired.reason_codes + ("PAYLOAD_ABSENT",),
                )
            usable = (acquired.payload is not None and acquired.availability in {"AVAILABLE", "PARTIAL"}
                      and not UNSAFE_REASONS.intersection(acquired.reason_codes))
            if usable and any(sample.observed_at_utc > finished for sample in acquired.rpc_inputs):
                acquired = self._degraded(acquired, "RPC_RESPONSE_AFTER_CUT", finished)
                usable = False
            if usable and acquired.from_cache and acquired.observed_at_utc is None:
                acquired = self._degraded(acquired, "CACHE_OBSERVATION_TIME_UNAVAILABLE", finished)
                usable = False

            if usable:
                acquired = self._bind_gmgn_fields(candidate, acquired)
                usable = acquired.payload is not None
            combined = acquired.provenance is not None and acquired.provenance.reducer == ACQUIRED_FIELD_REDUCER
            if usable and acquired.rpc_inputs:
                rpc_observed = self.source_history_store.accept_rpc_inputs(
                    candidate.chain, candidate.network, candidate.token_address, acquired.rpc_inputs,
                    evaluated_at=finished, combined=combined,
                )
                if combined:
                    if rpc_observed is None:
                        acquired = self._degraded(acquired, "ACQUIRED_RPC_INPUT_UNAVAILABLE", finished)
                        usable = False
                    else:
                        observed = min([rpc_observed] + [leaf.observed.at_utc for _, leaf in acquired.provenance.inputs])
                        acquired = replace(acquired, observed_at_utc=observed)
                elif component == "holder" and rpc_observed is not None:
                    acquired = replace(acquired, observed_at_utc=rpc_observed)
            rpc_comparison = acquired if usable and acquired.rpc_inputs and acquired.provenance is None else None
            observed = acquired.observed_at_utc or finished
            prior = None
            recovering_rpc = bool(acquired.rpc_inputs and component in existing_components)
            if usable and (acquired.from_cache or recovering_rpc):
                prior = self.source_history_store.match_acquisition(
                    component=component, chain=candidate.chain, network=candidate.network,
                    token_address=candidate.token_address,
                    observed_at_utc=None if acquired.rpc_inputs and not combined else observed,
                    evaluated_at_utc=finished, source_name=acquired.source, values=acquired.normalized_values,
                )
                if prior is not None and not acquired.from_cache:
                    if self.evidence_store.has_snapshot(prior.source_identity):
                        prior = None
                    else:
                        acquired = replace(acquired, from_cache=True,
                                           reason_codes=acquired.reason_codes + (CACHE_OBSERVATION_REUSED,))
                if prior is not None and acquired.rpc_inputs and not combined:
                    if prior.observed_at_utc <= observed:
                        observed = prior.observed_at_utc
                        values_at_observation = dict(acquired.normalized_values)
                        if "observed_at_utc" in values_at_observation:
                            values_at_observation["observed_at_utc"] = observed
                        acquired = replace(acquired, normalized_values=values_at_observation,
                                           observed_at_utc=observed, source_cutoff_utc=observed)
                    else:
                        acquired = self._degraded(acquired, "CACHE_HISTORY_UNAVAILABLE", finished)
                        usable = False
                elif prior is None and "STALE_BUT_VALID_CACHE" in acquired.reason_codes:
                    acquired = self._degraded(acquired, "CACHE_HISTORY_UNAVAILABLE", finished)
                    usable = False
                elif (prior is None and acquired.from_cache and acquired.rpc_inputs and component != "holder"
                      and not self._known_cached_creator(candidate, component, acquired, finished)):
                    # Legacy source-update triggers still follow live RPC reads.
                    # First-use cached mint/creator reads have their own shadow history.
                    acquired = replace(acquired, reason_codes=acquired.reason_codes + (
                        "CACHE_HISTORY_UNAVAILABLE", "NOT_SAFE_FOR_DECISION_AT_T",
                    ))
                    usable = False
            encoded = encode_signal_source_payload_v1(component, acquired.payload) if usable else None
            projection = acquired.fused_projection if usable else None
            if encoded is not None and projection is None and candidate.available_at_utc is not None:
                encoded["producer_available_at_utc"] = finished
            if projection is not None:
                encoded["fused_projection"] = projection.references
                prior = self.source_history_store.projection_at_or_before(
                    component=component, chain=candidate.chain, network=candidate.network,
                    token_address=candidate.token_address, source_identity=projection.source_identity,
                    evaluated_at_utc=finished,
                )
                if prior is not None and (prior.payload != encoded or prior.observed_at_utc != observed):
                    raise ValueError("fused activity projection identity conflict")
            wallet_window = _wallet_window_input(acquired)
            if encoded is not None and wallet_window is not None:
                encoded["wallet_window"] = [
                    {key: row[key] for key in ("wallet", "event_type", "timestamp")}
                    for row in wallet_window.content["members"]
                ]
            stable_source = (acquired.provider != "solana_rpc" or acquired.provenance is not None
                             or acquired.source == "solana_metadata_creator_at_t")
            if usable and stable_source and acquired.source != "canonical_fused_snapshot" and prior is None and projection is None:
                head = self.source_history_store.latest_at_or_before(
                    component=component, chain=candidate.chain, network=candidate.network,
                    token_address=candidate.token_address, evaluated_at_utc=finished,
                )
                if (head is not None and head.observed_at_utc is not None and head.source_name == acquired.source
                    and (not combined or head.observed_at_utc == observed)
                    and head.payload.get("wallet_window") == encoded.get("wallet_window")):
                    prior_data, current_data = head.payload["data"], encoded["data"]
                    same_typed_data = (self.strict_evidence and head.payload["payload_type"] == encoded["payload_type"]
                                       and prior_data == current_data)
                    if head.payload == encoded or same_typed_data or (
                        isinstance(prior_data, Mapping) and isinstance(current_data, Mapping)
                        and acquired_decision_values_v1(acquired.source, prior_data)
                        == acquired_decision_values_v1(acquired.source, current_data)
                    ):
                        prior = head
                        observed = head.observed_at_utc
            if projection is not None and prior is None and not self.strict_evidence:
                record_id = self.source_history_store.append(
                    component=component, chain=candidate.chain, network=candidate.network,
                    token_address=candidate.token_address, observed_at_utc=observed, persisted_at_utc=finished,
                    source_name=acquired.source, source_version=FUSED_PROJECTION_VERSION,
                    source_identity=projection.source_identity, payload=encoded,
                )
                prior = self.source_history_store.projection_at_or_before(
                    component=component, chain=candidate.chain, network=candidate.network,
                    token_address=candidate.token_address, source_identity=projection.source_identity, evaluated_at_utc=finished,
                )
                assert prior is not None and prior.record_id == record_id
            if prior is not None and (usable if self.strict_evidence else stable_source):
                acquired = replace(acquired, raw_references=acquired.raw_references + (
                    LEGACY_HISTORY_REFERENCE + prior.record_id,
                ))
            if component == "developer" and acquired.source == "solana_metadata_creator_at_t":
                rpc_developer = acquired if usable else None
            snapshot = self._snapshot(
                candidate=candidate, component=component, acquisition_id=acquisition_id,
                source_identity=f"{acquisition_id}:{component}:final",
                evaluated_at=finished, observed_at=observed,
                materialized_at=finished,
                cutoff=acquired.source_cutoff_utc or observed, acquired=acquired,
            )
            # Strict finals are visible only after their graph and decision history are durable.
            history_first = self.strict_evidence or bool(acquired.rpc_inputs or acquired.from_cache)

            def publish_graph():
                if rpc_comparison is not None:
                    self._record_rpc_comparison(snapshot, rpc_comparison)
                elif usable and acquired.provenance is not None:
                    result = publish_acquired_comparison_v1(
                        self.evidence_store.path, snapshot, acquired.provenance,
                        canonical_json(
                            encoded if encoded is not None else encode_signal_source_payload_v1(component, acquired.payload),
                        ).encode("ascii"),
                        rpc_inputs=acquired.rpc_inputs, minimum_free_disk_bytes=self.minimum_free_disk_bytes,
                        strict=self.strict_evidence,
                    )
                    if self.strict_evidence and result is None:
                        raise ValueError("ACQUIRED_HISTORY_UNAVAILABLE")
                elif self.strict_evidence and usable:
                    raise ValueError("FEATURE_LINEAGE_UNAVAILABLE")

            if self.strict_evidence:
                publish_graph()
            if not history_first:
                self.evidence_store.append(snapshot)
            history_id = None if prior is None else prior.record_id
            if usable and prior is None:
                history_id = self.source_history_store.append(
                    component=component, chain=candidate.chain, network=candidate.network,
                    token_address=candidate.token_address, observed_at_utc=observed,
                    persisted_at_utc=finished, source_name=acquired.source,
                    source_version=snapshot.schema_version if projection is None else FUSED_PROJECTION_VERSION,
                    source_identity=snapshot.snapshot_id if projection is None else projection.source_identity,
                    payload=encoded,
                )
            if not self.strict_evidence and comparison_enabled_v1():
                if rpc_comparison is not None:
                    attempt_comparison_v1("rpc_final", publish_graph)
                elif usable and acquired.provenance is not None:
                    attempt_comparison_v1("acquired_publication", publish_graph)
            if history_first:
                if self.strict_evidence and usable:
                    self.evidence_store.append(snapshot, history_record_id=history_id)
                else:
                    self.evidence_store.append(snapshot)
            result.append(snapshot)
        # Written after this candidate's history was read, so a token never
        # counts toward its own creator and later candidates see it only when
        # their cutoff is at or after this observation.
        if (
            self.developer_memory is not None and rpc_developer is not None
            and rpc_developer.source == "solana_metadata_creator_at_t"
            and rpc_developer.availability == "PARTIAL"
            and not rpc_developer.from_cache
            and rpc_developer.observed_at_utc is not None
        ):
            self.developer_memory.record_creator(
                chain=_canonical_chain(candidate.chain), token_address=candidate.token_address,
                identity=rpc_developer.normalized_values,
                observed_at_utc=next(
                    (sample.observed_at_utc for sample in rpc_developer.rpc_inputs
                     if sample.operation == "metadata_account"), rpc_developer.observed_at_utc,
                ), available_at_utc=finished,
            )
        if self.solana_rpc is not None:
            self.evidence_store.append_provider_health(
                "solana_rpc", finished, self.solana_rpc.status(),
            )
        if self.gmgn is not None:
            self.evidence_store.append_provider_health(
                "gmgn", finished, self.gmgn.status(),
            )
        return tuple(result)

    def _known_cached_creator(self, candidate, component, acquired, evaluated):
        if component != "developer" or acquired.provenance is None or not acquired.provenance.inputs:
            return False
        history = self.source_history_store.latest_at_or_before(
            component=component, chain=candidate.chain, network=candidate.network,
            token_address=candidate.token_address, evaluated_at_utc=evaluated,
        )
        metadata = next((leaf for leaf in acquired.rpc_inputs if leaf.operation == "metadata_account"), None)
        data = history.payload.get("data") if history is not None else None
        return (metadata is not None and isinstance(data, Mapping)
                and all(data.get(key) == value for key, value in metadata.content.items()))

    @staticmethod
    def _fair_order(
        candidates: tuple[EvidenceCandidateV1, ...],
    ) -> tuple[EvidenceCandidateV1, ...]:
        """Freshest first within each chain, then round-robin across chains.

        Ordering must happen before any truncation: a lexical sort cut to the
        queue limit starves every chain that sorts after the first one and
        keeps re-selecting the same lowest addresses.
        """
        by_chain: dict[str, list[EvidenceCandidateV1]] = {}
        for row in sorted(candidates, key=lambda row: (
            row.chain, row.network, row.token_address, row.source_identity,
        )):
            by_chain.setdefault(row.chain, []).append(row)
        # sorted() is stable, so lexical identity stays the tie breaker.
        queues = [
            sorted(rows, key=lambda row: row.observed_at_utc, reverse=True)
            for _, rows in sorted(by_chain.items())
        ]
        ordered: list[EvidenceCandidateV1] = []
        for index in range(max((len(queue) for queue in queues), default=0)):
            ordered.extend(queue[index] for queue in queues if index < len(queue))
        return tuple(ordered)

    def acquire(self, candidates: tuple[EvidenceCandidateV1, ...], *, register=None) -> tuple[FeatureEvidenceSnapshotV1, ...]:
        deadline = (
            time.monotonic() + self.acquisition_cycle_seconds
            if self.acquisition_cycle_seconds is not None else None
        )
        limit = AcquisitionLimit(deadline, self.cancelled) if deadline is not None or self.cancelled else None
        # Expensive enrichment is reserved for the freshest eligible market
        # candidates, shared fairly between the applicable chains.
        self.scheduler_stats["queued"] += len(candidates)
        eligible = self._fair_order(tuple(
            row for row in candidates if row.chain in self.gate.applicable_chains
        ))
        ranking = {row.source_identity: rank for rank, row in enumerate(eligible, 1)} if register else {}
        discarded = []
        if len(eligible) > self.gate.max_tokens_queued:
            self.scheduler_stats["suppressed_queue_limit"] += len(eligible) - self.gate.max_tokens_queued
            if register:
                discarded.extend((row, "QUEUE_CAP") for row in eligible[self.gate.max_tokens_queued:])
            eligible = eligible[:self.gate.max_tokens_queued]
        if self.gate.require_market_or_activity_evidence:
            before = len(eligible)
            if register:
                discarded.extend((row, "MISSING_ACTIVITY") for row in eligible if not row.activity_metrics)
            eligible = tuple(row for row in eligible if row.activity_metrics)
            self.scheduler_stats["suppressed_ineligible"] += before - len(eligible)
        now = datetime.fromisoformat(self.clock().replace("Z", "+00:00"))
        fresh = []
        for row in eligible:
            observed = datetime.fromisoformat(row.observed_at_utc.replace("Z", "+00:00"))
            if (observed <= now and now - observed <= timedelta(seconds=self.gate.max_evidence_age_seconds)
                    and (row.available_at_utc is None or utc_timestamp(row.available_at_utc) <= utc_timestamp(now.isoformat()))):
                fresh.append(row)
            else:
                self.scheduler_stats["suppressed_stale_candidate"] += 1
                if register:
                    discarded.append((row, "STALE_OR_FUTURE"))
        eligible = tuple(fresh)[:self.gate.max_candidates_per_cycle]
        if register:
            discarded.extend((row, "CANDIDATE_CAP") for row in fresh[self.gate.max_candidates_per_cycle:])
            discarded.extend((row, "CHAIN_DISABLED") for row in candidates if row.chain not in self.gate.applicable_chains)
        self.scheduler_stats["selected"] += len(eligible)
        output: list[FeatureEvidenceSnapshotV1] = []
        rpc_results: dict[str, dict[str, AcquiredComponentV1]] = {}
        with ThreadPoolExecutor(max_workers=self.max_concurrency) as executor:
            futures = {}
            for candidate in eligible:
                key = self._acquisition_id(candidate)
                if key in rpc_results:
                    continue
                rpc_results[key] = {}
                existing = {row.component_name for row in self.evidence_store.snapshots_for_acquisition(key)
                            if row.availability != "PENDING"}
                needed = RPC_COMPONENTS - existing
                if needed:
                    futures[executor.submit(self._rpc_components, candidate, limit, needed)] = key
            for future in as_completed(futures):
                rpc_results[futures[future]] = future.result()
        # SQLite ownership and append order stay single-threaded and deterministic.
        processed = set()
        for queue_ordinal, candidate in enumerate(eligible):
            if self.cancelled is not None and self.cancelled():
                break
            acquired = self.acquire_candidate(
                candidate, component_inputs=rpc_results[self._acquisition_id(candidate)], queue_ordinal=queue_ordinal,
                limit=limit,
            )
            output.extend(acquired)
            if register:
                processed.add(candidate.source_identity)
                reasons = sorted({reason for item in acquired for reason in item.reason_codes})
                register(candidate, ranking[candidate.source_identity], "SELECTED", reasons)
        if register:
            discarded.extend((row, "BUDGET_OR_STOP") for row in eligible if row.source_identity not in processed)
            for candidate, reason in discarded:
                register(candidate, ranking.get(candidate.source_identity), "DISCARDED", [reason])
        return tuple(sorted(output, key=lambda row: (row.evaluated_at_utc, row.snapshot_id)))


def _canonical_chain(value: str) -> str:
    normalized = value.strip().lower()
    return {"sol": "solana", "eth": "ethereum", "evm": "ethereum"}.get(normalized, normalized)


def _chain_aliases(value: str) -> tuple[str, ...]:
    canonical = _canonical_chain(value)
    return ("sol", "solana") if canonical == "solana" else (canonical,)


def _has_tables(connection: sqlite3.Connection, *names: str) -> bool:
    found = {
        str(row[0]) for row in connection.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        )
    }
    return set(names) <= found


def _minus_seconds(value: str, seconds: int) -> str:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return (parsed - timedelta(seconds=seconds)).astimezone(timezone.utc).isoformat(
        timespec="microseconds"
    ).replace("+00:00", "Z")


def _local_operand(candidate, fact, members, values, observed, *, dataset="intelligence"):
    source = SourceKeyV1(candidate.chain, candidate.network, "token", candidate.token_address,
                         "local", dataset, fact, 1)
    content = {"members": members, "fields": values}
    time = EvidenceTimeV1(observed, "local_source_reducer")
    return fact, EvidenceWriteV1(
        source, digest(content),
        EvidenceContentSchemaV1(EvidenceKindV1.EVENT, fact, 1, frozenset(content)),
        content, time, time,
    )


def _local_provenance(cutoff, prefix, operands, *, store="intelligence", empty_cohort_chain=None, **windows):
    return AcquiredProvenanceV1("acquired_fields/v1", tuple(operands), {
        "cutoff": cutoff, "prefix": prefix, "windows": windows, "store": store,
        **({"empty_cohort_chain": empty_cohort_chain} if empty_cohort_chain is not None else {}),
    })


def _wallet_window_input(acquired):
    if acquired is None or acquired.provenance is None:
        return None
    return next((leaf for role, leaf in acquired.provenance.inputs if role == "wallet_window"), None)


def _wallet_at_evaluation(candidate, acquired, evaluated):
    window = _wallet_window_input(acquired)
    if window is None:
        return acquired
    provenance = acquired.provenance
    context = provenance.read_context
    if evaluated == context["cutoff"]:
        return acquired
    members = wallet_window_members(window.content["members"], evaluated)
    if not members:
        return None
    wallet, _ = wallet_event_metrics(members)
    _, current = _local_operand(candidate, "wallet_window", members, {**window.content["fields"], **wallet},
                                max(row["timestamp"] for row in members))
    inputs = tuple((role, current if role == "wallet_window" else leaf) for role, leaf in provenance.inputs)
    return replace(
        acquired, payload={**acquired.payload, **wallet}, normalized_values={**acquired.normalized_values, **wallet},
        observed_at_utc=min(leaf.observed.at_utc for _, leaf in inputs),
        raw_references=tuple(current.identity if ref == window.identity else ref for ref in acquired.raw_references),
        provenance=replace(provenance, inputs=inputs, read_context={
            **context, "wallet_evaluated_at": evaluated,
            "windows": {**context["windows"], "wallet_after": wallet_window_start(evaluated)},
        }),
    )


def _reputation_operand(candidate, members, values, *, dataset="intelligence"):
    observed = max(
        utc_timestamp(row["label"]["labeled_at"] if row["label"] else row["first_seen"])
        for row in members
    )
    observed = max(observed, *(utc_timestamp(row["first_seen"]) for row in members))
    return _local_operand(candidate, "developer_cohort", members, values, observed, dataset=dataset)


def _migration_episodes(rows, token):
    return tuple(row for row in detect_migrations(
        rows, window_seconds=900, min_wallets=2, min_capital_usd=0.01,
    ) if row["destination_token"] == token)


def load_local_component_inputs_v1(
    path: str | Path, candidate: EvidenceCandidateV1, *, evaluated_at_utc: str, _pinned=None,
) -> dict[str, AcquiredComponentV1]:
    """Capture the exact eligible rows and sequence positions in one read transaction."""
    output: dict[str, AcquiredComponentV1] = {}
    aliases = _chain_aliases(candidate.chain)
    placeholders = ",".join("?" for _ in aliases)
    token = candidate.token_address
    cutoff = utc_timestamp(evaluated_at_utc)
    recent_cutoff = wallet_window_start(cutoff)
    event_filter = f"""SELECT id,chain,wallet,token,event_type,amount_usd,source,tx_hash,block_number,
                              source_time_utc(timestamp) AS timestamp
                         FROM wallet_events WHERE lower(chain) IN ({placeholders})
                          AND source_time_utc(timestamp)>? AND source_time_utc(timestamp)<=?"""
    read = nullcontext(_pinned) if _pinned is not None else pinned_local_read(Path(path).resolve())
    with read as (connection, prefix):
        def collect(query, params):
            return [dict(row) for row in connection.execute(query, params)]

        def add(name, values, source, availability, quality, reasons, operands, *, payload=None, **windows):
            output[name] = AcquiredComponentV1(
                values if payload is None else payload, values, availability, quality, source,
                "local", tuple(leaf.identity for _, leaf in operands), reasons,
                min(leaf.observed.at_utc for _, leaf in operands), source_cutoff_utc=cutoff,
                provenance=_local_provenance(cutoff, prefix, operands, **windows),
            )

        stored = []
        if _has_tables(connection, "capital_migrations"):
            stored = collect(
                f"""SELECT id,chain,source_token,destination_token,window_start,
                           source_time_utc(window_end) AS window_end,wallet_count,capital_usd,confidence
                      FROM capital_migrations WHERE lower(chain) IN ({placeholders})
                       AND destination_token=? AND source_time_utc(window_end)<=?
                     ORDER BY window_start,id""",
                (*aliases, token, cutoff),
            )

        if _has_tables(connection, "wallet_events"):
            rows = collect(event_filter + " AND token=? ORDER BY source_time_utc(wallet_events.timestamp),id",
                           (*aliases, recent_cutoff, cutoff, token))
            if rows:
                wallet, activity = wallet_event_metrics(rows)
                observed = rows[-1]["timestamp"]
                operands = [_local_operand(candidate, "wallet_window", rows, wallet, observed)]
                values = {**wallet, "migration_participation_count": sum(row["wallet_count"] for row in stored)}
                if stored:
                    operands.append(_local_operand(candidate, "migration_participation", stored, {
                        "migration_participation_count": values["migration_participation_count"],
                    }, max(row["window_end"] for row in stored)))
                else:
                    # Absence in this pinned view is a default, with no independent clock.
                    operands[0] = _local_operand(candidate, "wallet_window", rows, values, observed)
                add("wallet", values, "canonical_wallet_events_at_t", "PARTIAL", 0.65,
                    ("WALLET_QUALITY_NOT_CAPTURED",), operands, wallet_after=recent_cutoff)
                add("activity", activity, "canonical_wallet_events_at_t", "AVAILABLE", 0.9, (),
                    [_local_operand(candidate, "activity_window", rows, activity, observed)],
                    wallet_after=recent_cutoff)

        if _has_tables(connection, "wallet_relations"):
            relations = collect(
                f"""SELECT id,chain,token,source_wallet,target_wallet,relation_type,
                           source_time_utc(first_seen) AS first_seen,source
                      FROM wallet_relations WHERE lower(chain) IN ({placeholders}) AND token=?
                       AND source_time_utc(first_seen)<=? ORDER BY 7,id""",
                (*aliases, token, cutoff),
            )
            if relations:
                values = lineage_metrics(relations)
                add("lineage", values, "canonical_wallet_relations_at_t", "PARTIAL", 0.65,
                    ("MINIMAL_RELATION_EVIDENCE",),
                    [_local_operand(candidate, "lineage_links", relations, values, relations[-1]["first_seen"])])

        qualifying = [row for row in stored if row["wallet_count"] >= 2 and row["confidence"] is not None]
        if qualifying:
            payload = stored_migration_payload(qualifying)
            values = migration_metrics(payload)
            add("migration", values, "canonical_cme_at_t", "AVAILABLE", 0.8, (),
                [_local_operand(candidate, "migration_episodes", qualifying, values,
                                max(row["window_end"] for row in qualifying))], payload=payload)
        elif _has_tables(connection, "wallet_events"):
            migration_cutoff = _minus_seconds(cutoff, 900)
            rows = collect(event_filter + " ORDER BY source_time_utc(wallet_events.timestamp),id LIMIT 5000",
                           (*aliases, migration_cutoff, cutoff))
            episodes = _migration_episodes(rows, token)
            if episodes:
                values = migration_metrics(episodes)
                # CME emits UTC times without a suffix. These inputs were normalized before CME.
                observed = utc_timestamp(max(row["window_end"] for row in episodes) + "Z")
                add("migration", values, "bounded_cme_wallet_events_at_t", "PARTIAL", 0.65,
                    ("BOUNDED_LIVE_MIGRATION_EVIDENCE",), [
                        _local_operand(candidate, "migration_window", rows, values, observed),
                    ], payload=episodes, migration_after=migration_cutoff, migration_limit=5000)

        if _has_tables(connection, "tokens", "dev_entities", "dev_tokens"):
            has_intake = _has_tables(connection, "dev_link_intake")
            intake_join = "LEFT JOIN dev_link_intake i ON i.dev_token_id=dt.id" if has_intake else ""
            intake_fields = "i.available_at,i.identity_type" if has_intake else "NULL AS available_at,NULL AS identity_type"
            intake_filter = ("AND (i.available_at IS NULL OR source_time_utc(dt.first_seen)<=i.available_at "
                             "AND i.available_at<=?)" if has_intake else "")
            creator = connection.execute(
                f"""SELECT dt.id,de.chain,de.address,t.address AS token,dt.role,
                           source_time_utc(dt.first_seen) AS first_seen, {intake_fields}
                      FROM dev_tokens dt JOIN dev_entities de ON de.id=dt.dev_id
                      JOIN tokens t ON t.id=dt.token_id {intake_join}
                     WHERE lower(t.chain) IN ({placeholders}) AND t.address=? AND dt.role='creator'
                       AND source_time_utc(de.first_seen)<=? AND source_time_utc(dt.first_seen)<=? {intake_filter}
                     ORDER BY 6 DESC,dt.id DESC LIMIT 1""",
                (*aliases, token, cutoff, cutoff, *((cutoff,) if has_intake else ())),
            ).fetchone()
            if creator:
                link = dict(creator)
                members = reputation_members(connection, chain=link["chain"], address=link["address"],
                                             evaluated_at=cutoff, exclude_token_address=token)
                values = summarize_reputation(link["chain"], link["address"], [
                    row["label"]["outcome"] if row["label"] else "UNKNOWN" for row in members
                ])
                operands = [_local_operand(candidate, "creator_link", [link], {
                    "chain": link["chain"], "address": link["address"],
                }, link["first_seen"])]
                if members:
                    operands.append(_reputation_operand(candidate, members, values))
                else:
                    operands[0] = _local_operand(candidate, "creator_link", [link], values, link["first_seen"])
                add("developer", values, "developer_reputation_at_t", "PARTIAL", 0.7,
                    ("POINT_IN_TIME_OUTCOMES_ONLY",), operands)
    return output

_FUSED_METRIC_NAMES = ("buy_count_24h", "sell_count_24h", "swap_count_24h", "volume_1h_usd", "volume_24h_usd")


def _fused_candidate_from_row(snapshot_id: str, snapshot_json: str, network: str) -> tuple[tuple[str, str], EvidenceCandidateV1]:
    value = json.loads(snapshot_json)
    identity, when = value["identity"], value["time"]["fused_at_utc"]
    features = value.get("features", {})
    metrics = {
        name: features[name].get("value") for name in _FUSED_METRIC_NAMES
        if isinstance(features.get(name), dict) and features[name].get("availability") == "VALUE"
    }
    chain = _canonical_chain(str(identity["chain"]))
    token = str(identity["address"])
    if identity.get("snapshot_id", snapshot_id) != snapshot_id:
        raise ValueError("fused snapshot identity mismatch")
    snapshot = fused_snapshot_from_payload(value) if "provenance" in value else None
    projection = project_fused_v1(snapshot, "activity") if snapshot is not None and has_field_provenance_v1(snapshot) else None
    return (chain, token), EvidenceCandidateV1(
        chain, network, token, when, snapshot_id, digest(value),
        metrics if projection is None else projection.values, projection, value["time"].get("available_at_utc"),
    )


class FusedCandidateCursorRegressionErrorV1(RuntimeError):
    """The fused table lost rows the incremental loader had already consumed."""


class IncrementalFusedCandidateLoaderV1:
    """Latest fused candidate per (chain, token), read incrementally by rowid.

    The first ``load`` is a full pass; later calls decode only rows with
    ``rowid > cursor``.  Per token the candidate with the greatest
    ``(fused_at_utc, snapshot_id)`` wins, which is exactly the last-wins result
    of ``ORDER BY fused_at_utc,snapshot_id``.  The cursor is the rowid (rows
    arrive with ``fused_at_utc`` out of insertion order).  The table is
    append-only; if ``MAX(rowid)`` ever drops below the cursor the loader fails
    closed instead of resetting.  No connection is kept between calls.
    """

    def __init__(self, path: str | Path, *, network: str = "mainnet") -> None:
        self._path = Path(path).resolve()
        self._network = network
        self._cursor = 0
        self._best: dict[tuple[str, str], tuple[tuple[str, str], EvidenceCandidateV1]] = {}
        self.new_candidates: tuple[EvidenceCandidateV1, ...] = ()

    @property
    def cursor(self) -> int:
        return self._cursor

    def load(self) -> tuple[EvidenceCandidateV1, ...]:
        connection = sqlite3.connect(self._path.as_uri() + "?mode=ro", uri=True)
        connection.row_factory = sqlite3.Row
        try:
            connection.execute("BEGIN")
            top = connection.execute("SELECT MAX(rowid) FROM fused_v1_snapshots").fetchone()[0]
            if self._cursor and (top is None or int(top) < self._cursor):
                raise FusedCandidateCursorRegressionErrorV1(
                    f"fused_v1_snapshots MAX(rowid)={top} is below the consumed cursor {self._cursor}"
                )
            rows = connection.execute(
                "SELECT rowid AS rid,snapshot_id,fused_at_utc,snapshot_json FROM fused_v1_snapshots "
                "WHERE rowid>? ORDER BY rowid", (self._cursor,),
            ).fetchall()
        finally:
            connection.close()
        # Stage the update so a decode failure leaves cursor and state intact.
        staged: dict[tuple[str, str], tuple[tuple[str, str], EvidenceCandidateV1]] = {}
        new = []
        for row in rows:
            key, candidate = _fused_candidate_from_row(row["snapshot_id"], row["snapshot_json"], self._network)
            new.append(candidate)
            order = (row["fused_at_utc"], row["snapshot_id"])
            current = staged.get(key) or self._best.get(key)
            if current is None or order > current[0]:
                staged[key] = (order, candidate)
        self._best.update(staged)
        self.new_candidates = tuple(new)
        if rows:
            self._cursor = int(rows[-1]["rid"])
        return tuple(self._best[key][1] for key in sorted(self._best))


def load_fused_candidates_v1(path: str | Path, *, network: str = "mainnet") -> tuple[EvidenceCandidateV1, ...]:
    return IncrementalFusedCandidateLoaderV1(path, network=network).load()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fused-db", type=Path, required=True)
    parser.add_argument("--output-root", type=Path, required=True)
    parser.add_argument("--network", default="mainnet")
    parser.add_argument("--duration", type=float, default=1800.0)
    parser.add_argument("--interval", type=float, default=60.0)
    parser.add_argument("--max-candidates", type=int, default=4)
    parser.add_argument("--max-queued", type=int, default=64)
    parser.add_argument("--max-evidence-age", type=int, default=172800)
    parser.add_argument("--max-concurrency", type=int, default=2)
    parser.add_argument("--rpc-max-requests-per-minute", type=int, default=12)
    parser.add_argument("--rpc-min-interval", type=float, default=0.0)
    parser.add_argument("--rpc-timeout", type=float, default=12.0)
    parser.add_argument("--rpc-cache-max-entries", type=int, default=512)
    parser.add_argument("--rpc-url-env", default="SOLANA_RPC_URL")
    parser.add_argument("--disable-rpc", action="store_true")
    parser.add_argument(
        "--gmgn-mode", choices=("auto", "disabled", "enabled"), default="auto",
        help="Optional read-only enrichment; auto enables only when GMGN_API_KEY exists.",
    )
    parser.add_argument("--gmgn-max-requests-per-minute", type=int, default=6)
    parser.add_argument("--gmgn-min-interval", type=float, default=1.0)
    parser.add_argument("--gmgn-timeout", type=float, default=12.0)
    parser.add_argument("--gmgn-cooldown", type=float, default=60.0)
    parser.add_argument("--gmgn-cache-max-entries", type=int, default=128)
    parser.add_argument("--intelligence-db", type=Path)
    parser.add_argument(
        "--chain", action="append", choices=("robinhood", "solana"),
        help="Restrict the versioned candidate gate to one or more chains.",
    )
    args = parser.parse_args(argv)
    if not 1 <= args.duration <= 14400 or not 1 <= args.interval <= 600:
        raise ValueError("duration/interval outside controlled smoke bounds")
    root = args.output_root
    root.mkdir(parents=True, exist_ok=True)
    endpoint = os.getenv(args.rpc_url_env, "").strip()
    rpc_kwargs = {
        "timeout_seconds": args.rpc_timeout,
        "max_requests_per_minute": args.rpc_max_requests_per_minute,
        "min_interval_seconds": args.rpc_min_interval,
        "cache_max_entries": args.rpc_cache_max_entries,
    }
    rpc = (
        None if args.disable_rpc
        else SolanaTokenEvidenceClientV1(endpoint, **rpc_kwargs)
        if endpoint else SolanaTokenEvidenceClientV1(**rpc_kwargs)
    )
    key_present = bool(os.getenv("GMGN_API_KEY", "").strip())
    gmgn_enabled = args.gmgn_mode != "disabled" and key_present
    gmgn = GMGNEvidenceProviderV1(
        enabled=True,
        max_requests_per_minute=args.gmgn_max_requests_per_minute,
        min_interval_seconds=args.gmgn_min_interval,
        timeout_seconds=args.gmgn_timeout,
        cooldown_seconds=args.gmgn_cooldown,
        cache_max_entries=args.gmgn_cache_max_entries,
    ) if gmgn_enabled else None
    gate = CandidateAcquisitionGateV1(
        max_candidates_per_cycle=args.max_candidates,
        max_tokens_queued=args.max_queued,
        max_evidence_age_seconds=args.max_evidence_age,
        applicable_chains=tuple(args.chain or ("robinhood", "solana")),
    )
    with FeatureEvidenceStoreV1(root / "feature-evidence.sqlite3") as evidence, \
            SignalSourceHistoryStoreV1(root / "source-history.sqlite3") as history:
        acquirer = LiveFeatureEvidenceAcquirerV1(
            evidence_store=evidence, source_history_store=history, solana_rpc=rpc,
            gmgn=gmgn,
            intelligence_db=args.intelligence_db, gate=gate,
            max_concurrency=args.max_concurrency,
        )
        started = time.monotonic()
        cycles = 0
        processed: set[str] = set()
        while time.monotonic() - started < args.duration:
            candidates = tuple(
                row for row in load_fused_candidates_v1(args.fused_db, network=args.network)
                if row.source_identity not in processed and row.chain in gate.applicable_chains
            )
            candidates = tuple(sorted(candidates, key=lambda row: (
                row.chain, row.network, row.token_address, row.source_identity,
            )))
            queue = tuple(sorted(
                candidates, key=lambda row: row.observed_at_utc, reverse=True,
            ))[:gate.max_tokens_queued]
            acquirer.acquire(queue)
            processed.update(
                str(plan["plan"]["candidate"]["source_identity"])
                for plan in evidence.plans()
            )
            cycles += 1
            remaining = args.duration - (time.monotonic() - started)
            if remaining <= 0:
                break
            time.sleep(min(args.interval, remaining))
        report = {
            "cycles": cycles, "processed_source_identities": len(processed),
            "gate_policy_digest": gate.policy_digest,
            "scheduler": dict(acquirer.scheduler_stats), **evidence.summary(),
        }
        (root / "report.json").write_text(
            json.dumps(report, sort_keys=True, indent=2) + "\n", encoding="utf-8",
        )
        print(json.dumps(report, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())


__all__ = [
    "AcquiredComponentV1", "EvidenceCandidateV1", "LiveFeatureEvidenceAcquirerV1",
    "FusedCandidateCursorRegressionErrorV1", "IncrementalFusedCandidateLoaderV1",
    "load_fused_candidates_v1", "load_local_component_inputs_v1", "main",
]
