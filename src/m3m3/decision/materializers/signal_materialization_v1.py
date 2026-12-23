"""Deterministic point-in-time orchestration from durable stores to fusion."""
from __future__ import annotations

from dataclasses import dataclass, field
import time
from types import MappingProxyType
from typing import Any, Mapping

from m3m3.decision.adapters.common_v1 import (
    SignalEvaluationIdentityV1, SignalSourceBindingV1,
)
from m3m3.decision.signal_contract_v1 import (
    SignalFusionResultV1, canonical_digest, canonical_utc,
)
from m3m3.decision.signal_fusion_v1 import fuse_signals
from m3m3.decision.signal_policy_v1 import SignalFusionPolicyV1
from m3m3.decision.source_binding_v1 import (
    SignalBindingResultV1, SignalSourceSetV1, bind_signal_sources_v1,
)

from .activity_materializer_v1 import materialize_activity_v1
from .common_v1 import MATERIALIZER_STATUSES_V1, MaterializedSourceV1
from .developer_materializer_v1 import materialize_developer_v1
from .holder_materializer_v1 import materialize_holder_v1
from .lineage_materializer_v1 import materialize_lineage_v1
from .liquidity_materializer_v1 import materialize_liquidity_v1
from .market_materializer_v1 import materialize_market_v1
from .market_watch_materializer_v1 import materialize_market_watch_v1
from .migration_materializer_v1 import materialize_migration_v1
from .security_materializer_v1 import materialize_security_v1
from .wallet_materializer_v1 import materialize_wallet_v1


SIGNAL_MATERIALIZATION_SCHEMA_V1 = "m3m3-signal-materialization-result/v1"
SIGNAL_MATERIALIZATION_VERSION_V1 = "m3m3-signal-materialization/v1"
MATERIALIZED_COMPONENTS_V1 = (
    "wallet", "lineage", "activity", "market_watch", "market", "liquidity",
    "security", "holder", "developer", "migration",
)


@dataclass(frozen=True)
class SignalMaterializationRepositoriesV1:
    """Read handles supplied explicitly; no materializer discovers resources."""

    history: Any | None = None
    event_store: Any | None = None
    trade_store: Any | None = None
    fused_connection: Any | None = None
    explicit_migration: SignalSourceBindingV1 | None = None
    explicit_migration_persisted_at_utc: str | None = None


@dataclass(frozen=True)
class _HistoryAtCutV1:
    history: Any
    cut: int
    market_snapshot_id: str | None

    def latest_at_or_before(self, **scope):
        return self.history.latest_at_or_before(
            **scope, history_cut=self.cut,
            **({"market_snapshot_id": self.market_snapshot_id} if self.market_snapshot_id is not None else {}),
        )


def _source_descriptor(source: SignalSourceBindingV1 | None) -> Mapping[str, Any] | None:
    if source is None:
        return None
    return {
        "chain": source.chain,
        "network": source.network,
        "token_address": source.token_address,
        "observed_at_utc": source.observed_at_utc,
        "source_name": source.source_name,
        "source_version": source.source_version,
        "source_identity": source.source_identity,
        "source_digest": source.digest,
        **({"fused_projection": source.projection_references} if source.projection_references is not None else {}),
    }


def _semantic_payload(
    *, identity: SignalEvaluationIdentityV1, evaluated_at_utc: str,
    outcomes: Mapping[str, MaterializedSourceV1],
) -> dict[str, Any]:
    available = tuple(name for name, value in sorted(outcomes.items()) if value.status == "CONNECTED")
    missing = tuple(name for name, value in sorted(outcomes.items()) if value.status == "MISSING")
    stale = tuple(name for name, value in sorted(outcomes.items()) if value.status == "STALE")
    invalid = tuple(name for name, value in sorted(outcomes.items()) if value.status == "INVALID")
    not_applicable = tuple(
        name for name, value in sorted(outcomes.items()) if value.status == "NOT_APPLICABLE"
    )
    rejections = {
        name: value.point_in_time_rejections
        for name, value in sorted(outcomes.items())
        if value.point_in_time_rejections
    }
    versions = {
        "orchestrator": SIGNAL_MATERIALIZATION_VERSION_V1,
        **{
            f"materializer:{name}": outcome.materializer_version
            for name, outcome in sorted(outcomes.items())
        },
    }
    for name, outcome in sorted(outcomes.items()):
        if outcome.source is not None:
            versions[f"source:{name}:{outcome.source.source_name}"] = (
                outcome.source.source_version
            )
    return {
        "schema_version": SIGNAL_MATERIALIZATION_SCHEMA_V1,
        "materialization_version": SIGNAL_MATERIALIZATION_VERSION_V1,
        "identity": {
            "chain": identity.chain,
            "network": identity.network,
            "token_address": identity.token_address,
        },
        "evaluated_at_utc": canonical_utc(evaluated_at_utc),
        "sources": {
            name: {
                "status": outcome.status,
                "reason": outcome.reason,
                "materializer_version": outcome.materializer_version,
                "point_in_time_rejections": outcome.point_in_time_rejections,
                "source_persisted_at_utc": outcome.source_persisted_at_utc,
                "source_record_id": outcome.source_record_id,
                "source": _source_descriptor(outcome.source),
            }
            for name, outcome in sorted(outcomes.items())
        },
        "meta": {
            "available_sources": list(available),
            "missing_sources": list(missing),
            "stale_sources": list(stale),
            "invalid_sources": list(invalid),
            "not_applicable_sources": list(not_applicable),
            "point_in_time_rejections": rejections,
            "point_in_time_rejection_count": sum(rejections.values()),
            "source_versions": dict(sorted(versions.items())),
        },
    }


@dataclass(frozen=True)
class SignalMaterializationResultV1:
    identity: SignalEvaluationIdentityV1
    evaluated_at_utc: str
    sources: SignalSourceSetV1
    outcomes: Mapping[str, MaterializedSourceV1]
    materialization_digest: str
    materialization_latency_ms: float
    materialization_version: str = SIGNAL_MATERIALIZATION_VERSION_V1
    schema_version: str = SIGNAL_MATERIALIZATION_SCHEMA_V1

    def __post_init__(self) -> None:
        if not isinstance(self.identity, SignalEvaluationIdentityV1):
            raise ValueError("validated signal evaluation identity required")
        if not isinstance(self.sources, SignalSourceSetV1):
            raise ValueError("validated SignalSourceSetV1 required")
        evaluated = canonical_utc(self.evaluated_at_utc)
        outcomes = dict(self.outcomes)
        if tuple(sorted(outcomes)) != tuple(sorted(MATERIALIZED_COMPONENTS_V1)):
            raise ValueError("materialization must contain every canonical source")
        for name, outcome in outcomes.items():
            if not isinstance(outcome, MaterializedSourceV1) or outcome.component != name:
                raise ValueError("validated component materialization outcomes required")
            if outcome.status not in MATERIALIZER_STATUSES_V1:
                raise ValueError("unsupported materialization status")
            if getattr(self.sources, name) is not outcome.source:
                raise ValueError("source set must preserve materializer bindings")
        if (not isinstance(self.materialization_latency_ms, (int, float))
                or isinstance(self.materialization_latency_ms, bool)
                or self.materialization_latency_ms < 0):
            raise ValueError("materialization latency must be nonnegative")
        if self.materialization_version != SIGNAL_MATERIALIZATION_VERSION_V1:
            raise ValueError("unsupported materialization version")
        if self.schema_version != SIGNAL_MATERIALIZATION_SCHEMA_V1:
            raise ValueError("unsupported materialization result schema")
        object.__setattr__(self, "evaluated_at_utc", evaluated)
        object.__setattr__(self, "outcomes", MappingProxyType(dict(sorted(outcomes.items()))))
        object.__setattr__(self, "materialization_latency_ms", round(
            float(self.materialization_latency_ms), 6,
        ))
        if self.materialization_digest != self.calculated_materialization_digest:
            raise ValueError("materialization digest mismatch")

    def _group(self, status: str) -> tuple[str, ...]:
        return tuple(name for name, value in self.outcomes.items() if value.status == status)

    @property
    def available_sources(self) -> tuple[str, ...]:
        return self._group("CONNECTED")

    @property
    def missing_sources(self) -> tuple[str, ...]:
        return self._group("MISSING")

    @property
    def stale_sources(self) -> tuple[str, ...]:
        return self._group("STALE")

    @property
    def invalid_sources(self) -> tuple[str, ...]:
        return self._group("INVALID")

    @property
    def not_applicable_sources(self) -> tuple[str, ...]:
        return self._group("NOT_APPLICABLE")

    @property
    def point_in_time_rejections(self) -> Mapping[str, int]:
        return MappingProxyType({
            name: outcome.point_in_time_rejections
            for name, outcome in self.outcomes.items()
            if outcome.point_in_time_rejections
        })

    @property
    def point_in_time_rejection_count(self) -> int:
        return sum(outcome.point_in_time_rejections for outcome in self.outcomes.values())

    @property
    def source_versions(self) -> Mapping[str, str]:
        versions = {
            "orchestrator": self.materialization_version,
            **{
                f"materializer:{name}": outcome.materializer_version
                for name, outcome in self.outcomes.items()
            },
        }
        for name, outcome in self.outcomes.items():
            if outcome.source is not None:
                versions[f"source:{name}:{outcome.source.source_name}"] = (
                    outcome.source.source_version
                )
        return MappingProxyType(dict(sorted(versions.items())))

    def to_dict(self, *, semantic: bool = False) -> dict[str, Any]:
        result = _semantic_payload(
            identity=self.identity, evaluated_at_utc=self.evaluated_at_utc,
            outcomes=self.outcomes,
        )
        if semantic:
            return result
        result["materialization_digest"] = self.materialization_digest
        result["observability"] = {
            "materialization_latency_ms": self.materialization_latency_ms,
        }
        return result

    @property
    def calculated_materialization_digest(self) -> str:
        return canonical_digest(self.to_dict(semantic=True))


@dataclass(frozen=True)
class MaterializeAndFuseResultV1:
    materialization: SignalMaterializationResultV1
    binding: SignalBindingResultV1
    fusion: SignalFusionResultV1


def materialize_signal_sources_v1(
    *, identity: SignalEvaluationIdentityV1, evaluated_at_utc: str,
    repositories: SignalMaterializationRepositoriesV1 = SignalMaterializationRepositoriesV1(),
    history_cut: int | None = None,
    market_snapshot_id: str | None = None,
) -> SignalMaterializationResultV1:
    """Read only the durable information available at ``evaluated_at_utc``."""
    started = time.perf_counter_ns()
    if not isinstance(identity, SignalEvaluationIdentityV1):
        raise ValueError("validated signal evaluation identity required")
    if not isinstance(repositories, SignalMaterializationRepositoriesV1):
        raise ValueError("validated materialization repositories required")
    if market_snapshot_id is not None and history_cut is None:
        raise ValueError("market snapshot requires a history cut")
    if history_cut is not None:
        if repositories.history is None:
            raise ValueError("trigger history cut requires a history reader")
        repositories = SignalMaterializationRepositoriesV1(
            history=_HistoryAtCutV1(repositories.history, history_cut, market_snapshot_id),
        )
    evaluated = canonical_utc(evaluated_at_utc)
    outcomes = {
        "wallet": materialize_wallet_v1(
            repositories.history, identity=identity, evaluated_at_utc=evaluated,
        ),
        "lineage": materialize_lineage_v1(
            repositories.history, identity=identity, evaluated_at_utc=evaluated,
        ),
        "activity": materialize_activity_v1(
            history=repositories.history, event_store=repositories.event_store,
            trade_store=repositories.trade_store,
            connection=repositories.fused_connection, identity=identity,
            evaluated_at_utc=evaluated,
        ),
        "market_watch": materialize_market_watch_v1(
            repositories.history, identity=identity, evaluated_at_utc=evaluated,
        ),
        "market": materialize_market_v1(
            history=repositories.history, connection=repositories.fused_connection,
            identity=identity, evaluated_at_utc=evaluated,
        ),
        "liquidity": materialize_liquidity_v1(
            history=repositories.history, connection=repositories.fused_connection,
            identity=identity, evaluated_at_utc=evaluated,
        ),
        "security": materialize_security_v1(
            repositories.history, identity=identity, evaluated_at_utc=evaluated,
        ),
        "holder": materialize_holder_v1(
            repositories.history, connection=repositories.fused_connection,
            identity=identity, evaluated_at_utc=evaluated,
        ),
        "developer": materialize_developer_v1(
            repositories.history, identity=identity, evaluated_at_utc=evaluated,
        ),
        "migration": materialize_migration_v1(
            history=repositories.history,
            explicit_source=repositories.explicit_migration,
            explicit_persisted_at_utc=repositories.explicit_migration_persisted_at_utc,
            identity=identity, evaluated_at_utc=evaluated,
        ),
    }
    sources = SignalSourceSetV1(**{
        name: outcomes[name].source for name in MATERIALIZED_COMPONENTS_V1
    })
    latency = (time.perf_counter_ns() - started) / 1_000_000.0
    return SignalMaterializationResultV1(
        identity, evaluated, sources, outcomes,
        canonical_digest(_semantic_payload(
            identity=identity, evaluated_at_utc=evaluated, outcomes=outcomes,
        )), latency,
    )


def materialize_and_fuse_v1(
    *, identity: SignalEvaluationIdentityV1, evaluated_at_utc: str,
    evaluation_id: str, token_symbol: str | None = None,
    repositories: SignalMaterializationRepositoriesV1 = SignalMaterializationRepositoriesV1(),
    fusion_policy: SignalFusionPolicyV1 = SignalFusionPolicyV1(),
) -> MaterializeAndFuseResultV1:
    """Compose the read-only materialization, adapter and fusion boundaries."""
    materialization = materialize_signal_sources_v1(
        identity=identity, evaluated_at_utc=evaluated_at_utc,
        repositories=repositories,
    )
    binding = bind_signal_sources_v1(
        identity=identity, evaluated_at_utc=evaluated_at_utc,
        evaluation_id=evaluation_id, sources=materialization.sources,
        token_symbol=token_symbol,
    )
    fusion = fuse_signals(
        binding.fusion_input, evaluated_at_utc=evaluated_at_utc,
        policy=fusion_policy,
    )
    return MaterializeAndFuseResultV1(materialization, binding, fusion)


__all__ = [
    "MATERIALIZED_COMPONENTS_V1", "SIGNAL_MATERIALIZATION_SCHEMA_V1",
    "SIGNAL_MATERIALIZATION_VERSION_V1", "MaterializeAndFuseResultV1",
    "SignalMaterializationRepositoriesV1", "SignalMaterializationResultV1",
    "materialize_and_fuse_v1", "materialize_signal_sources_v1",
]
