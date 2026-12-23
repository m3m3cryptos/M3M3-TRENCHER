from __future__ import annotations

from dataclasses import dataclass, replace
from decimal import Decimal
from typing import Callable

import pytest

from m3m3.data_contract.observation import ObservationValue
from m3m3.decision.adapters.activity_signal_adapter_v1 import (
    ACTIVITY_ADAPTER_POLICY_V1, adapt_activity_signals_v1,
)
from m3m3.decision.adapters.common_v1 import (
    SignalAdapterPolicyV1, SignalEvaluationIdentityV1, SignalSourceBindingV1,
    SignalSourceIdentityError,
)
from m3m3.decision.adapters.developer_signal_adapter_v1 import (
    DEVELOPER_ADAPTER_POLICY_V1, adapt_developer_signals_v1,
)
from m3m3.decision.adapters.holder_signal_adapter_v1 import (
    HOLDER_ADAPTER_POLICY_V1, adapt_holder_signals_v1,
)
from m3m3.decision.adapters.lineage_signal_adapter_v1 import (
    LINEAGE_ADAPTER_POLICY_V1, adapt_lineage_signals_v1,
)
from m3m3.decision.adapters.liquidity_signal_adapter_v1 import (
    LIQUIDITY_ADAPTER_POLICY_V1, adapt_liquidity_signals_v1,
)
from m3m3.decision.adapters.market_signal_adapter_v1 import (
    MARKET_ADAPTER_POLICY_V1, adapt_market_signals_v1,
)
from m3m3.decision.adapters.market_watch_signal_adapter_v1 import (
    MARKET_WATCH_ADAPTER_POLICY_V1, adapt_market_watch_signals_v1,
)
from m3m3.decision.adapters.migration_signal_adapter_v1 import (
    MIGRATION_ADAPTER_POLICY_V1, adapt_migration_signals_v1,
)
from m3m3.decision.adapters.security_signal_adapter_v1 import (
    SECURITY_ADAPTER_POLICY_V1, adapt_security_signals_v1,
)
from m3m3.decision.adapters.wallet_signal_adapter_v1 import (
    WALLET_ADAPTER_POLICY_V1, adapt_wallet_signals_v1,
)
from m3m3.decision.signal_contract_v1 import (
    SignalFusionInputV1, SignalNamespaceV1, SignalStatus,
)
from m3m3.decision.signal_fusion_v1 import fuse_signals, replay_signal_fusion
from m3m3.decision.signal_policy_v1 import SignalFusionPolicyV1
from m3m3.decision.source_binding_v1 import (
    SignalSourceSetV1, bind_signal_sources_v1,
)
from m3m3.events.canonical_trade_v1 import (
    CanonicalAssetAmountV1, CanonicalAssetReferenceV1, CanonicalWalletTradeV1,
)
from m3m3.events.live_downstream_lineage_v1 import LiveTokenLineageWatchV1
from m3m3.events.targeted_market_watch_v1 import TargetedMarketWatchV1
from m3m3.events.wallet_performance_profile_v1 import (
    WalletHorizonPerformanceV1, WalletPerformanceProfileV1,
)
from m3m3.events.wallet_v1 import CanonicalWalletEventV1
from m3m3.fusion.v1 import (
    TOKEN_INFO_SOURCE_IDENTIFIER, SourceObservation, fuse_observations,
)
from m3m3.risk.contracts import RiskAssessment


NOW = "2026-10-14T12:05:00Z"
OBSERVED = "2026-10-14T12:00:00Z"
TOKEN = "So11111111111111111111111111111111111111112"
OTHER_TOKEN = "Other1111111111111111111111111111111111111"
IDENTITY = SignalEvaluationIdentityV1("solana", "mainnet", TOKEN)


def _horizon() -> WalletHorizonPerformanceV1:
    return WalletHorizonPerformanceV1(
        horizon_seconds=300, trade_count=2, matured_count=2, pending_count=0,
        complete_count=2, partial_count=0, insufficient_count=0,
        close_evaluable_count=2, close_coverage_bps=10_000,
        positive_directional_close_count=1, flat_directional_close_count=0,
        negative_directional_close_count=1, positive_directional_close_rate_bps=5_000,
        median_directional_close_return_bps=Decimal("25"),
        median_max_favorable_excursion_bps=Decimal("100"),
        median_max_adverse_excursion_bps=Decimal("-50"),
        buy_evaluable_count=1, buy_plus_20_hit_count=1, buy_plus_50_hit_count=0,
        buy_plus_100_hit_count=0, sell_evaluable_count=1,
        sell_followed_by_20_drop_count=1, sell_followed_by_50_drop_count=0,
        largest_abs_directional_return_share_bps=6_000,
        degraded_price_outcome_count=0, reason_counts=(),
    )


def _wallet_profiles() -> tuple[WalletPerformanceProfileV1, ...]:
    return (
        WalletPerformanceProfileV1(
            "sol", "wallet-b", 2, 1, 1, 2, "2026-10-14T11:50:00Z",
            OBSERVED, (_horizon(),),
        ),
        WalletPerformanceProfileV1(
            "sol", "wallet-a", 2, 1, 1, 1, "2026-10-14T11:55:00Z",
            OBSERVED, (_horizon(),),
        ),
    )


def _activity_events() -> tuple[CanonicalWalletEventV1, ...]:
    common = dict(
        chain="sol", wallet_address="wallet-a", token_address=TOKEN,
        token_amount=Decimal("10"), token_decimals=6,
        source_identifier="fixture:activity/v1", raw_evidence_hash="0" * 64,
    )
    return (
        CanonicalWalletEventV1(
            tx_hash="tx-sell", event_index=1,
            block_timestamp_utc="2026-10-14T11:59:00Z", observed_at_utc=OBSERVED,
            event_type="SELL", source_event_id="sell-1", usd_value=Decimal("40"),
            **common,
        ),
        CanonicalWalletEventV1(
            tx_hash="tx-buy", event_index=0,
            block_timestamp_utc="2026-10-14T11:58:00Z", observed_at_utc=OBSERVED,
            event_type="BUY", source_event_id="buy-1", usd_value=Decimal("60"),
            **common,
        ),
    )


def _lineages() -> tuple[LiveTokenLineageWatchV1, ...]:
    asset = CanonicalAssetReferenceV1.token(TOKEN)
    return (
        LiveTokenLineageWatchV1(
            "lineage-b", "solana:mainnet", "root-b", "wallet-b", asset,
            100, 6, "2026-10-14T11:50:00Z", "AMBIGUOUS",
            "2026-10-14T11:50:00Z", "2026-10-14T13:00:00Z", 4, 20, 2, 1,
            ("AMBIGUOUS_SOURCE",),
        ),
        LiveTokenLineageWatchV1(
            "lineage-a", "solana:mainnet", "root-a", "wallet-a", asset,
            100, 6, "2026-10-14T11:45:00Z", "ACTIVE",
            "2026-10-14T11:45:00Z", "2026-10-14T13:00:00Z", 4, 20, 3, 2,
        ),
    )


def _market_watches() -> tuple[TargetedMarketWatchV1, ...]:
    asset = CanonicalAssetReferenceV1.token(TOKEN)
    return (
        TargetedMarketWatchV1(
            "solana:mainnet", asset, "DISCOVERY", "trigger-b",
            "2026-10-14T11:58:00Z", "2026-10-14T11:58:00Z",
            "2026-10-14T13:00:00Z", 60, "ACTIVE", None, None,
            "2026-10-14T12:06:00Z", 2, 1,
        ),
    )


def _market_snapshot():
    def value(item, unit, path):
        return ObservationValue.observed(
            item, unit=unit, source_path=path, observed_at=OBSERVED,
        )

    source = SourceObservation(
        observation_id="market-source-1", chain="sol", address=TOKEN,
        captured_at_utc=OBSERVED, source_identifier=TOKEN_INFO_SOURCE_IDENTIFIER,
        features={
            "liquidity_usd": value(200.0, "USD", "$.liquidity"),
            "holder_count": value(25, "count", "$.holders"),
            "volume_24h_usd": value(1000.0, "USD", "$.volume24"),
            "volume_1h_usd": value(100.0, "USD", "$.volume1"),
            "buy_count_24h": value(3, "count", "$.buys"),
            "sell_count_24h": value(1, "count", "$.sells"),
            "swap_count_24h": value(4, "count", "$.swaps"),
            "price_usd": value(2.0, "USD", "$.price"),
            "market_cap_usd": value(1000.0, "USD", "$.market_cap"),
        },
    )
    return fuse_observations((source,), fused_at_utc=OBSERVED).snapshot


def _security() -> RiskAssessment:
    return RiskAssessment(
        status="LEGACY_ASSESSMENT", hard_reject=True, risk_score=60,
        quality_score=80, confidence="HIGH",
        reject_reasons=("authority_hazard",),
    )


def _holder() -> dict:
    return {
        "returned_holders": 20, "top5_concentration": 0.4,
        "top10_concentration": 0.6, "fresh_wallet_rate": 0.2,
        "synchronized_rate": 0.1, "synchronized_count": 2,
    }


def _developer() -> dict:
    return {
        "chain": "sol", "address": "creator-a", "token_count": 10,
        "labeled_count": 8, "rug_rate": 0.1, "failure_rate": 0.2,
        "success_rate": 0.7, "outcomes": {"RUG": 1, "SUCCESS": 7},
    }


def _migration() -> tuple[dict, ...]:
    return (
        {"chain": "sol", "source_token": "SourceB", "destination_token": TOKEN,
         "wallet_count": 3, "capital_usd": 300, "confidence": 0.9,
         "window_start": "2026-10-14T11:59:00Z"},
        {"chain": "sol", "source_token": "SourceA", "destination_token": TOKEN,
         "wallet_count": 1, "capital_usd": 100, "confidence": 0.6,
         "window_start": "2026-10-14T11:58:00Z"},
    )


def _binding(name: str, payload, *, token: str = TOKEN) -> SignalSourceBindingV1:
    return SignalSourceBindingV1(
        "solana", "mainnet", token, OBSERVED, f"fixture:{name}", "v1",
        f"fixture-{name}-identity", payload,
    )


@dataclass(frozen=True)
class AdapterCase:
    name: str
    adapter: Callable
    policy: SignalAdapterPolicyV1
    source: SignalSourceBindingV1


@pytest.fixture(scope="module")
def adapter_cases() -> tuple[AdapterCase, ...]:
    snapshot = _market_snapshot()
    return (
        AdapterCase("wallet", adapt_wallet_signals_v1, WALLET_ADAPTER_POLICY_V1,
                    _binding("wallet", _wallet_profiles())),
        AdapterCase("lineage", adapt_lineage_signals_v1, LINEAGE_ADAPTER_POLICY_V1,
                    _binding("lineage", _lineages())),
        AdapterCase("activity", adapt_activity_signals_v1, ACTIVITY_ADAPTER_POLICY_V1,
                    _binding("activity", _activity_events())),
        AdapterCase("market_watch", adapt_market_watch_signals_v1, MARKET_WATCH_ADAPTER_POLICY_V1,
                    _binding("market-watch", _market_watches())),
        AdapterCase("market", adapt_market_signals_v1, MARKET_ADAPTER_POLICY_V1,
                    _binding("market", snapshot)),
        AdapterCase("liquidity", adapt_liquidity_signals_v1, LIQUIDITY_ADAPTER_POLICY_V1,
                    _binding("liquidity", snapshot)),
        AdapterCase("security", adapt_security_signals_v1, SECURITY_ADAPTER_POLICY_V1,
                    _binding("security", _security())),
        AdapterCase("holder", adapt_holder_signals_v1, HOLDER_ADAPTER_POLICY_V1,
                    _binding("holder", _holder())),
        AdapterCase("developer", adapt_developer_signals_v1, DEVELOPER_ADAPTER_POLICY_V1,
                    _binding("developer", _developer())),
        AdapterCase("migration", adapt_migration_signals_v1, MIGRATION_ADAPTER_POLICY_V1,
                    _binding("migration", _migration())),
    )


def _values(namespace: SignalNamespaceV1):
    return (*namespace.facts.values(), *namespace.scores.values())


def _reordered_payload(payload):
    if isinstance(payload, tuple):
        return tuple(reversed(payload))
    if isinstance(payload, dict):
        return dict(reversed(tuple(payload.items())))
    return payload


def test_all_ten_adapters_have_realistic_happy_paths(adapter_cases):
    assert len(adapter_cases) == 10
    for case in adapter_cases:
        namespace = case.adapter(case.source, identity=IDENTITY, evaluated_at_utc=NOW)
        assert any(value.status is SignalStatus.AVAILABLE for value in _values(namespace)), case.name
        assert not any(value.status is SignalStatus.INVALID for value in _values(namespace)), case.name


@pytest.mark.parametrize("case_index", range(10))
def test_adapter_source_missing_is_explicit(adapter_cases, case_index):
    case = adapter_cases[case_index]
    namespace = case.adapter(None, identity=IDENTITY, evaluated_at_utc=NOW)
    assert namespace.scores
    assert all(value.status is SignalStatus.MISSING for value in _values(namespace))
    assert all(value.normalized_score is None for value in namespace.scores.values())


@pytest.mark.parametrize("case_index", range(10))
def test_adapter_empty_source_is_missing_not_neutral(adapter_cases, case_index):
    case = adapter_cases[case_index]
    empty = replace(case.source, payload=())
    namespace = case.adapter(empty, identity=IDENTITY, evaluated_at_utc=NOW)
    assert all(value.status is SignalStatus.MISSING for value in _values(namespace))
    assert not any(value.normalized_score == 0.5 for value in namespace.scores.values())


@pytest.mark.parametrize("case_index", range(10))
def test_adapter_malformed_source_is_invalid(adapter_cases, case_index):
    case = adapter_cases[case_index]
    malformed = replace(case.source, payload=object())
    namespace = case.adapter(malformed, identity=IDENTITY, evaluated_at_utc=NOW)
    assert any(value.status is SignalStatus.INVALID for value in _values(namespace))


@pytest.mark.parametrize("case_index", range(10))
def test_adapter_missing_reliable_timestamp_is_invalid(adapter_cases, case_index):
    case = adapter_cases[case_index]
    undated = replace(case.source, observed_at_utc=None)
    namespace = case.adapter(undated, identity=IDENTITY, evaluated_at_utc=NOW)
    assert any(value.status is SignalStatus.INVALID for value in _values(namespace))


@pytest.mark.parametrize("case_index", range(10))
def test_adapter_stale_source_preserves_values_and_status(adapter_cases, case_index):
    case = adapter_cases[case_index]
    strict = replace(case.policy, stale_after_seconds=0)
    namespace = case.adapter(
        case.source, identity=IDENTITY, evaluated_at_utc=NOW, policy=strict,
    )
    present = [value for value in _values(namespace) if value.value is not None or value.normalized_score is not None]
    assert present
    assert all(value.status is SignalStatus.STALE for value in present), case.name
    assert all(value.observed_at_utc != NOW for value in present)


@pytest.mark.parametrize("case_index", range(10))
def test_adapter_identity_mismatch_fails_closed(adapter_cases, case_index):
    case = adapter_cases[case_index]
    mismatched = replace(case.source, token_address=OTHER_TOKEN)
    with pytest.raises(SignalSourceIdentityError):
        case.adapter(mismatched, identity=IDENTITY, evaluated_at_utc=NOW)


@pytest.mark.parametrize("case_index", range(10))
def test_adapter_ordering_is_deterministic(adapter_cases, case_index):
    case = adapter_cases[case_index]
    reordered = replace(case.source, payload=_reordered_payload(case.source.payload))
    one = case.adapter(case.source, identity=IDENTITY, evaluated_at_utc=NOW)
    two = case.adapter(reordered, identity=IDENTITY, evaluated_at_utc=NOW)
    assert one.to_dict() == two.to_dict()


@pytest.mark.parametrize("case_index", range(10))
def test_adapter_namespace_roundtrip_is_canonical(adapter_cases, case_index):
    case = adapter_cases[case_index]
    namespace = case.adapter(case.source, identity=IDENTITY, evaluated_at_utc=NOW)
    assert SignalNamespaceV1.from_dict(namespace.to_dict()).to_dict() == namespace.to_dict()


@pytest.mark.parametrize("case_index", range(10))
def test_adapter_provenance_preserves_source_and_adapter(adapter_cases, case_index):
    case = adapter_cases[case_index]
    namespace = case.adapter(case.source, identity=IDENTITY, evaluated_at_utc=NOW)
    present = [value for value in _values(namespace) if value.status is SignalStatus.AVAILABLE]
    assert present
    for value in present:
        assert f"{case.source.source_name}@{case.source.source_version}" in value.source
        assert f"adapter:{case.policy.adapter_version}" in value.source
        assert f"identity:{case.source.source_identity}" in value.source
        assert "sha256:" in value.source


def test_wallet_adapter_maps_existing_performance_metric_only(adapter_cases):
    namespace = adapter_cases[0].adapter(adapter_cases[0].source, identity=IDENTITY, evaluated_at_utc=NOW)
    assert namespace.facts["trade_count"].value == 4
    assert namespace.scores["positive_directional_close_rate_300s"].normalized_score == 0.5
    assert namespace.scores["positive_directional_close_rate_300s"].quality == 0.75


def test_lineage_adapter_keeps_state_factual_without_inventing_score(adapter_cases):
    namespace = adapter_cases[1].adapter(adapter_cases[1].source, identity=IDENTITY, evaluated_at_utc=NOW)
    assert namespace.facts["active_lineage_count"].value == 1
    assert namespace.facts["ambiguous_lineage_count"].value == 1
    assert namespace.scores["lineage_score"].status is SignalStatus.MISSING


def test_activity_adapter_maps_counts_volume_and_observed_time(adapter_cases):
    namespace = adapter_cases[2].adapter(adapter_cases[2].source, identity=IDENTITY, evaluated_at_utc=NOW)
    assert namespace.facts["buy_volume_usd"].value == 60.0
    assert namespace.facts["sell_volume_usd"].value == 40.0
    assert namespace.facts["buy_event_share"].value == 0.5
    assert namespace.scores["activity_score"].status is SignalStatus.MISSING
    assert namespace.facts["event_count"].observed_at_utc == "2026-10-14T12:00:00.000000Z"


def test_activity_adapter_does_not_turn_unknown_usd_volume_into_zero(adapter_cases):
    unknown = replace(_activity_events()[0], usd_value=None)
    source = replace(adapter_cases[2].source, payload=(unknown,))
    namespace = adapt_activity_signals_v1(source, identity=IDENTITY, evaluated_at_utc=NOW)
    assert namespace.facts["sell_volume_usd"].status is SignalStatus.MISSING
    assert namespace.facts["sell_volume_usd"].value is None


def test_activity_adapter_accepts_wallet_rpc_canonical_trades_without_inventing_usd(adapter_cases):
    trade = CanonicalWalletTradeV1(
        "solana:mainnet", "signature-1", "wallet-a", OBSERVED, "BUY",
        CanonicalAssetAmountV1.from_raw(CanonicalAssetReferenceV1.token(TOKEN), 10, 0),
        CanonicalAssetAmountV1.from_raw(CanonicalAssetReferenceV1.token(OTHER_TOKEN), 20, 0),
        "1" * 64, "2" * 64, "fixture:wallet-rpc-trade/v1", "3" * 64,
    )
    source = replace(adapter_cases[2].source, payload=(trade,))
    namespace = adapt_activity_signals_v1(source, identity=IDENTITY, evaluated_at_utc=NOW)
    assert namespace.facts["buy_count"].value == 1
    assert namespace.facts["buy_volume_usd"].status is SignalStatus.MISSING
    assert namespace.facts["buy_event_share"].value == 1.0


def test_market_watch_adapter_exposes_trigger_without_directional_score(adapter_cases):
    namespace = adapter_cases[3].adapter(adapter_cases[3].source, identity=IDENTITY, evaluated_at_utc=NOW)
    assert namespace.facts["latest_trigger_type"].value == "DISCOVERY"
    assert namespace.scores["market_watch_score"].status is SignalStatus.MISSING


def test_market_and_liquidity_adapters_preserve_units_in_names_and_existing_ratio(adapter_cases):
    market = adapter_cases[4].adapter(adapter_cases[4].source, identity=IDENTITY, evaluated_at_utc=NOW)
    liquidity = adapter_cases[5].adapter(adapter_cases[5].source, identity=IDENTITY, evaluated_at_utc=NOW)
    assert market.facts["price_usd"].value == 2.0
    assert market.facts["buy_tx_share_24h"].value == 0.75
    assert market.scores["market_score"].status is SignalStatus.MISSING
    assert liquidity.facts["liquidity_usd"].value == 200.0
    assert liquidity.facts["liquidity_to_market_cap_ratio"].value == 0.2
    assert liquidity.scores["liquidity_score"].status is SignalStatus.MISSING


def test_security_adapter_maps_risk_without_emitting_decision_status(adapter_cases):
    namespace = adapter_cases[6].adapter(adapter_cases[6].source, identity=IDENTITY, evaluated_at_utc=NOW)
    assert namespace.facts["legacy_risk_score_0_100"].value == 60.0
    assert namespace.scores["security_score"].normalized_score == 0.4
    assert namespace.hard_negative_flags == ("legacy_risk:authority_hazard",)
    assert "LEGACY_ASSESSMENT" not in str(namespace.to_dict())


def test_partial_holder_developer_and_migration_rules_are_explicit(adapter_cases):
    holder = adapter_cases[7].adapter(adapter_cases[7].source, identity=IDENTITY, evaluated_at_utc=NOW)
    developer = adapter_cases[8].adapter(adapter_cases[8].source, identity=IDENTITY, evaluated_at_utc=NOW)
    migration = adapter_cases[9].adapter(adapter_cases[9].source, identity=IDENTITY, evaluated_at_utc=NOW)
    assert holder.facts["top5_concentration_percent"].value == 0.4
    assert holder.scores["holder_score"].status is SignalStatus.MISSING
    assert developer.scores["historical_success_rate"].normalized_score == 0.7
    assert developer.scores["historical_success_rate"].quality == 0.8
    assert migration.facts["migrating_wallet_count"].value == 4
    assert migration.scores["migration_confidence"].normalized_score == pytest.approx(0.825)


@pytest.mark.parametrize(
    ("case_index", "payload"),
    (
        (7, {"returned_holders": 1.5}),
        (7, {"top5_concentration": 101.0}),
        (8, {**_developer(), "token_count": 10.5}),
        (8, {**_developer(), "rug_rate": -0.1}),
        (9, ({**_migration()[0], "wallet_count": 1.5},)),
        (9, ({**_migration()[0], "confidence": 1.1},)),
        (9, ({**_migration()[0], "source_token": TOKEN},)),
    ),
)
def test_partial_source_metrics_reject_lossy_or_out_of_range_values(
        adapter_cases, case_index, payload):
    case = adapter_cases[case_index]
    namespace = case.adapter(
        replace(case.source, payload=payload), identity=IDENTITY, evaluated_at_utc=NOW,
    )
    assert any(value.status is SignalStatus.INVALID for value in _values(namespace))


def test_nested_source_identity_mismatch_fails_closed(adapter_cases):
    event = replace(_activity_events()[0], token_address=OTHER_TOKEN)
    source = replace(adapter_cases[2].source, payload=(event,))
    with pytest.raises(SignalSourceIdentityError):
        adapt_activity_signals_v1(source, identity=IDENTITY, evaluated_at_utc=NOW)

    migration = dict(_migration()[0], destination_token=OTHER_TOKEN)
    source = replace(adapter_cases[9].source, payload=(migration,))
    with pytest.raises(SignalSourceIdentityError):
        adapt_migration_signals_v1(source, identity=IDENTITY, evaluated_at_utc=NOW)


def test_lineage_is_not_applicable_to_robinhood_without_source_invention():
    identity = SignalEvaluationIdentityV1("robinhood", "mainnet", "RH:TOKEN")
    namespace = adapt_lineage_signals_v1(None, identity=identity, evaluated_at_utc=NOW)
    assert namespace.scores["lineage_score"].status is SignalStatus.NOT_APPLICABLE


def _connected_sources(adapter_cases, *, partial_components: bool) -> SignalSourceSetV1:
    by_name = {case.name: case.source for case in adapter_cases}
    return SignalSourceSetV1(
        wallet=by_name["wallet"], lineage=by_name["lineage"],
        activity=by_name["activity"], market_watch=by_name["market_watch"],
        market=by_name["market"], security=by_name["security"],
        holder=None if partial_components else by_name["holder"],
        developer=None if partial_components else by_name["developer"],
        migration=None if partial_components else by_name["migration"],
    )


def test_source_binding_integration_marks_unavailable_partial_sources_missing(adapter_cases):
    bound = bind_signal_sources_v1(
        identity=IDENTITY, evaluated_at_utc=NOW, evaluation_id="integration-1",
        sources=_connected_sources(adapter_cases, partial_components=True),
        token_symbol="TOKEN",
    )
    assert {"wallet", "lineage", "activity", "market", "market_watch", "liquidity", "security"} \
        <= set(bound.adapters_available)
    assert {"holder", "developer", "migration"} <= set(bound.adapters_missing)
    assert bound.adapters_invalid == ()
    result = fuse_signals(bound.fusion_input, evaluated_at_utc=NOW)
    assert result.provenance.input_digest == bound.fusion_input.input_digest
    assert result.aggregate_score is not None


def test_binding_and_fusion_are_deterministic_across_order_restart_and_replay(adapter_cases):
    sources = _connected_sources(adapter_cases, partial_components=False)
    one = bind_signal_sources_v1(
        identity=IDENTITY, evaluated_at_utc=NOW, evaluation_id="deterministic-1",
        sources=sources,
    )
    reordered = SignalSourceSetV1(**{
        name: (None if source is None else replace(source, payload=_reordered_payload(source.payload)))
        for name, source in sources.__dict__.items()
    })
    two = bind_signal_sources_v1(
        identity=IDENTITY, evaluated_at_utc=NOW, evaluation_id="deterministic-1",
        sources=reordered,
    )
    assert one.fusion_input.input_digest == two.fusion_input.input_digest
    restored = SignalFusionInputV1.from_json(one.fusion_input.to_json())
    assert restored.input_digest == one.fusion_input.input_digest
    policy = SignalFusionPolicyV1()
    live = fuse_signals(one.fusion_input, evaluated_at_utc=NOW, policy=policy)
    replayed = replay_signal_fusion(
        restored.to_dict(), evaluated_at_utc=NOW, policy_payload=policy.to_dict(),
    )
    assert live.provenance.result_digest == replayed.provenance.result_digest
    assert one.to_dict()["input_digest"] == two.to_dict()["input_digest"]


def test_binding_runtime_latency_is_not_part_of_semantic_digest(adapter_cases):
    sources = _connected_sources(adapter_cases, partial_components=True)
    one = bind_signal_sources_v1(
        identity=IDENTITY, evaluated_at_utc=NOW, evaluation_id="latency-1", sources=sources,
    )
    two = bind_signal_sources_v1(
        identity=IDENTITY, evaluated_at_utc=NOW, evaluation_id="latency-1", sources=sources,
    )
    assert one.fusion_input.input_digest == two.fusion_input.input_digest
    assert one.binding_latency_ms >= 0 and two.binding_latency_ms >= 0


@pytest.mark.parametrize(
    "identity",
    (
        SignalEvaluationIdentityV1("solana", "mainnet", OTHER_TOKEN),
        SignalEvaluationIdentityV1("robinhood", "mainnet", "RH:TOKEN"),
    ),
)
def test_orchestrator_rejects_cross_token_and_cross_chain_sources(adapter_cases, identity):
    with pytest.raises(SignalSourceIdentityError):
        bind_signal_sources_v1(
            identity=identity, evaluated_at_utc=NOW, evaluation_id="mismatch",
            sources=SignalSourceSetV1(wallet=adapter_cases[0].source),
        )
