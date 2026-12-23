"""Deterministic orchestration from bound sources to SignalFusionInputV1."""
from __future__ import annotations

from dataclasses import dataclass
import time

from m3m3.decision.signal_contract_v1 import SignalFusionInputV1, SignalNamespaceV1, SignalStatus

from .adapters.activity_signal_adapter_v1 import ACTIVITY_ADAPTER_POLICY_V1, adapt_activity_signals_v1
from .adapters.common_v1 import (
    SignalEvaluationIdentityV1, SignalSourceBindingV1, merge_namespaces, namespace_status,
)
from .adapters.developer_signal_adapter_v1 import DEVELOPER_ADAPTER_POLICY_V1, adapt_developer_signals_v1
from .adapters.holder_signal_adapter_v1 import HOLDER_ADAPTER_POLICY_V1, adapt_holder_signals_v1
from .adapters.lineage_signal_adapter_v1 import LINEAGE_ADAPTER_POLICY_V1, adapt_lineage_signals_v1
from .adapters.liquidity_signal_adapter_v1 import LIQUIDITY_ADAPTER_POLICY_V1, adapt_liquidity_signals_v1
from .adapters.market_signal_adapter_v1 import MARKET_ADAPTER_POLICY_V1, adapt_market_signals_v1
from .adapters.market_watch_signal_adapter_v1 import (
    MARKET_WATCH_ADAPTER_POLICY_V1, adapt_market_watch_signals_v1,
)
from .adapters.migration_signal_adapter_v1 import MIGRATION_ADAPTER_POLICY_V1, adapt_migration_signals_v1
from .adapters.security_signal_adapter_v1 import SECURITY_ADAPTER_POLICY_V1, adapt_security_signals_v1
from .adapters.wallet_signal_adapter_v1 import WALLET_ADAPTER_POLICY_V1, adapt_wallet_signals_v1


SOURCE_BINDING_VERSION = "m3m3-signal-source-orchestrator/v1"


@dataclass(frozen=True)
class SignalSourceSetV1:
    wallet: SignalSourceBindingV1 | None = None
    lineage: SignalSourceBindingV1 | None = None
    activity: SignalSourceBindingV1 | None = None
    market_watch: SignalSourceBindingV1 | None = None
    market: SignalSourceBindingV1 | None = None
    liquidity: SignalSourceBindingV1 | None = None
    security: SignalSourceBindingV1 | None = None
    holder: SignalSourceBindingV1 | None = None
    developer: SignalSourceBindingV1 | None = None
    migration: SignalSourceBindingV1 | None = None


@dataclass(frozen=True)
class SignalBindingResultV1:
    fusion_input: SignalFusionInputV1
    adapters_available: tuple[str, ...]
    adapters_missing: tuple[str, ...]
    adapters_stale: tuple[str, ...]
    adapters_invalid: tuple[str, ...]
    adapters_not_applicable: tuple[str, ...]
    signals_emitted: int
    signals_missing: int
    binding_latency_ms: float
    binding_version: str = SOURCE_BINDING_VERSION

    def to_dict(self) -> dict:
        return {
            "binding_version": self.binding_version,
            "input_digest": self.fusion_input.input_digest,
            "adapters_available": list(self.adapters_available),
            "adapters_missing": list(self.adapters_missing),
            "adapters_stale": list(self.adapters_stale),
            "adapters_invalid": list(self.adapters_invalid),
            "adapters_not_applicable": list(self.adapters_not_applicable),
            "signals_emitted": self.signals_emitted,
            "signals_missing": self.signals_missing,
            "binding_latency_ms": self.binding_latency_ms,
        }


def _versions(sources: SignalSourceSetV1) -> dict[str, str]:
    adapters = {
        "wallet": WALLET_ADAPTER_POLICY_V1, "lineage": LINEAGE_ADAPTER_POLICY_V1,
        "activity": ACTIVITY_ADAPTER_POLICY_V1, "market_watch": MARKET_WATCH_ADAPTER_POLICY_V1,
        "market": MARKET_ADAPTER_POLICY_V1, "liquidity": LIQUIDITY_ADAPTER_POLICY_V1,
        "security": SECURITY_ADAPTER_POLICY_V1, "holder": HOLDER_ADAPTER_POLICY_V1,
        "developer": DEVELOPER_ADAPTER_POLICY_V1, "migration": MIGRATION_ADAPTER_POLICY_V1,
    }
    result = {f"adapter:{name}": policy.adapter_version for name, policy in adapters.items()}
    for name in adapters:
        source = getattr(sources, name)
        if source is not None:
            result[f"source:{name}:{source.source_name}"] = source.source_version
    result["orchestrator"] = SOURCE_BINDING_VERSION
    return result


def bind_signal_sources_v1(
    *, identity: SignalEvaluationIdentityV1, evaluated_at_utc: str, evaluation_id: str,
    sources: SignalSourceSetV1 = SignalSourceSetV1(), token_symbol: str | None = None,
) -> SignalBindingResultV1:
    started = time.perf_counter_ns()
    if not isinstance(identity, SignalEvaluationIdentityV1):
        raise ValueError("validated signal evaluation identity required")
    if not isinstance(sources, SignalSourceSetV1):
        raise ValueError("validated SignalSourceSetV1 required")
    adapter_results = {
        "wallet": adapt_wallet_signals_v1(sources.wallet, identity=identity, evaluated_at_utc=evaluated_at_utc),
        "lineage": adapt_lineage_signals_v1(sources.lineage, identity=identity, evaluated_at_utc=evaluated_at_utc),
        "activity": adapt_activity_signals_v1(sources.activity, identity=identity, evaluated_at_utc=evaluated_at_utc),
        "market_watch": adapt_market_watch_signals_v1(
            sources.market_watch, identity=identity, evaluated_at_utc=evaluated_at_utc,
        ),
        "market": adapt_market_signals_v1(sources.market, identity=identity, evaluated_at_utc=evaluated_at_utc),
        "liquidity": adapt_liquidity_signals_v1(
            sources.liquidity or sources.market, identity=identity, evaluated_at_utc=evaluated_at_utc,
        ),
        "security": adapt_security_signals_v1(sources.security, identity=identity, evaluated_at_utc=evaluated_at_utc),
        "holder": adapt_holder_signals_v1(sources.holder, identity=identity, evaluated_at_utc=evaluated_at_utc),
        "developer": adapt_developer_signals_v1(sources.developer, identity=identity, evaluated_at_utc=evaluated_at_utc),
        "migration": adapt_migration_signals_v1(sources.migration, identity=identity, evaluated_at_utc=evaluated_at_utc),
    }
    namespaces = {
        "wallet": adapter_results["wallet"],
        "holder": adapter_results["holder"],
        "developer": adapter_results["developer"],
        "lineage": adapter_results["lineage"],
        "migration": adapter_results["migration"],
        "market": merge_namespaces(adapter_results["market"], adapter_results["market_watch"]),
        "liquidity": adapter_results["liquidity"],
        "activity": adapter_results["activity"],
        "security": adapter_results["security"],
    }
    fusion_input = SignalFusionInputV1(
        identity.chain, identity.network, identity.token_address, evaluated_at_utc,
        evaluation_id, token_symbol, **namespaces, source_versions=_versions(sources),
    )
    statuses = {name: namespace_status(value) for name, value in adapter_results.items()}
    grouped = {status: tuple(sorted(name for name, value in statuses.items() if value == status))
               for status in ("CONNECTED", "MISSING", "STALE", "INVALID", "NOT_APPLICABLE")}
    signals = [value for namespace in namespaces.values()
               for value in (*namespace.facts.values(), *namespace.scores.values())]
    emitted = sum(value.status in {SignalStatus.AVAILABLE, SignalStatus.STALE} for value in signals)
    missing = sum(value.status is SignalStatus.MISSING for value in signals)
    latency = (time.perf_counter_ns() - started) / 1_000_000.0
    return SignalBindingResultV1(
        fusion_input, grouped["CONNECTED"], grouped["MISSING"], grouped["STALE"],
        grouped["INVALID"], grouped["NOT_APPLICABLE"], emitted, missing,
        round(latency, 6),
    )


def build_signal_fusion_input_v1(**kwargs) -> SignalFusionInputV1:
    return bind_signal_sources_v1(**kwargs).fusion_input


__all__ = [
    "SOURCE_BINDING_VERSION", "SignalBindingResultV1", "SignalSourceSetV1",
    "bind_signal_sources_v1", "build_signal_fusion_input_v1",
]
