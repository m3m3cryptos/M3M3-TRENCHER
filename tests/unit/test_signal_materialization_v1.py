from __future__ import annotations

from dataclasses import dataclass, replace
from decimal import Decimal
import json
import sqlite3

import pytest

from m3m3.data_contract.observation import ObservationValue
from m3m3.decision.adapters.common_v1 import (
    SignalEvaluationIdentityV1, SignalSourceBindingV1, SignalSourceIdentityError,
)
from m3m3.decision.adapters.activity_signal_adapter_v1 import adapt_activity_signals_v1
from m3m3.decision.adapters.security_signal_adapter_v1 import adapt_security_signals_v1
from m3m3.decision.materializers.common_v1 import (
    append_signal_source_snapshot_v1,
)
from m3m3.decision.materializers.lineage_materializer_v1 import materialize_lineage_v1
from m3m3.decision.materializers.market_watch_materializer_v1 import (
    materialize_market_watch_v1,
)
from m3m3.decision.materializers.signal_materialization_v1 import (
    SignalMaterializationRepositoriesV1, materialize_and_fuse_v1,
    materialize_signal_sources_v1,
)
from m3m3.decision.signal_contract_v1 import SignalStatus, canonical_utc
from m3m3.events.canonical_trade_v1 import (
    CanonicalAssetAmountV1, CanonicalAssetReferenceV1, CanonicalWalletTradeV1,
)
from m3m3.events.live_downstream_lineage_v1 import LiveTokenLineageWatchV1
from m3m3.events.targeted_market_watch_v1 import TargetedMarketWatchV1
from m3m3.events.wallet_performance_profile_v1 import (
    WalletHorizonPerformanceV1, WalletPerformanceProfileV1,
)
from m3m3.events.wallet_v1 import CanonicalWalletEventV1, evidence_hash
from m3m3.fusion.v1 import (
    TOKEN_INFO_SOURCE_IDENTIFIER, SourceObservation, fuse_observations,
)
from m3m3.risk.contracts import RiskAssessment
from m3m3.storage.canonical_wallet_trade_v1 import CanonicalWalletTradeStoreV1
from m3m3.storage.fused_v1 import append_fused_snapshot, open_fused_v1
from m3m3.storage.signal_source_history_v1 import (
    SignalSourceHistoryReaderV1, SignalSourceHistoryStoreV1,
)
from m3m3.storage.wallet_events_v1 import WalletEventStoreV1


T0 = "2026-10-14T11:00:00Z"
T1 = "2026-10-14T12:00:00Z"
T2 = "2026-10-14T13:00:00Z"
TOKEN = "So11111111111111111111111111111111111111112"
OTHER_TOKEN = "Other1111111111111111111111111111111111111"
IDENTITY = SignalEvaluationIdentityV1("solana", "mainnet", TOKEN)


def test_projected_activity_facts_and_share_keep_operand_clocks(tmp_path):
    buy_at, sell_at, evaluated = "2026-10-14T11:01:00Z", "2026-10-14T11:01:05Z", "2026-10-14T11:10:20Z"
    values = {"volume_24h_usd": 1000, "buy_count_24h": 30, "sell_count_24h": 10}
    fields = {
        name: {"observed_at_utc": canonical_utc(observed), "observation_id": observation, "digest": digest * 64}
        for name, observed, observation, digest in (
            ("volume_24h_usd", T0, "volume", "a"),
            ("buy_count_24h", buy_at, "buy", "b"),
            ("sell_count_24h", sell_at, "sell", "c"),
        )
    }
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        append_signal_source_snapshot_v1(
            history, component="activity", persisted_at_utc=sell_at,
            source=SignalSourceBindingV1(
                "solana", "mainnet", TOKEN, T0, "fixture:activity", "v1", "activity", values,
                projection_references=fields,
            ),
        )
        materialized = materialize_signal_sources_v1(
            identity=IDENTITY, evaluated_at_utc=evaluated,
            repositories=SignalMaterializationRepositoriesV1(history=history),
        )
    facts = adapt_activity_signals_v1(
        materialized.sources.activity, identity=IDENTITY, evaluated_at_utc=evaluated,
    ).facts
    assert facts["volume_24h_usd"].status is SignalStatus.STALE
    assert facts["buy_count_24h"].observed_at_utc == canonical_utc(buy_at)
    assert facts["sell_count_24h"].observed_at_utc == canonical_utc(sell_at)
    share = facts["buyer_event_share_24h"]
    assert (share.status, share.value, share.observed_at_utc) == (SignalStatus.AVAILABLE, 0.75, canonical_utc(buy_at))
    assert json.loads(share.source.split("|fields:", 1)[1]) == {
        name: fields[name] for name in ("buy_count_24h", "sell_count_24h")
    }


def _horizon(rate: int = 5000) -> WalletHorizonPerformanceV1:
    return WalletHorizonPerformanceV1(
        horizon_seconds=300, trade_count=2, matured_count=2, pending_count=0,
        complete_count=2, partial_count=0, insufficient_count=0,
        close_evaluable_count=2, close_coverage_bps=10_000,
        positive_directional_close_count=1, flat_directional_close_count=0,
        negative_directional_close_count=1,
        positive_directional_close_rate_bps=rate,
        median_directional_close_return_bps=Decimal("25"),
        median_max_favorable_excursion_bps=Decimal("100"),
        median_max_adverse_excursion_bps=Decimal("-50"),
        buy_evaluable_count=1, buy_plus_20_hit_count=1,
        buy_plus_50_hit_count=0, buy_plus_100_hit_count=0,
        sell_evaluable_count=1, sell_followed_by_20_drop_count=1,
        sell_followed_by_50_drop_count=0,
        largest_abs_directional_return_share_bps=6000,
        degraded_price_outcome_count=0, reason_counts=(),
    )


def _wallet(observed: str = T0, *, rate: int = 5000) -> tuple[WalletPerformanceProfileV1, ...]:
    return (WalletPerformanceProfileV1(
        "sol", "wallet-a", 2, 1, 1, 1, "2026-10-14T10:00:00Z",
        observed, (_horizon(rate),),
    ),)


def _lineage(state: str, observed: str) -> tuple[LiveTokenLineageWatchV1, ...]:
    return (LiveTokenLineageWatchV1(
        "lineage-a", "solana:mainnet", "root-a", "wallet-a",
        CanonicalAssetReferenceV1.token(TOKEN), 100, 6,
        "2026-10-14T10:00:00Z", state, observed,
        "2026-10-14T14:00:00Z", 4, 20, 2, 1,
        () if state == "ACTIVE" else ("AMBIGUOUS_SOURCE",),
    ),)


def _watch(trigger_type: str, observed: str) -> tuple[TargetedMarketWatchV1, ...]:
    return (TargetedMarketWatchV1(
        "solana:mainnet", CanonicalAssetReferenceV1.token(TOKEN),
        trigger_type, f"trigger-{trigger_type.lower()}", observed, observed,
        "2026-10-14T14:00:00Z", 60, "ACTIVE", None, None,
        "2026-10-14T12:05:00Z", 2, 1,
    ),)


def _security() -> RiskAssessment:
    return RiskAssessment(
        status="LEGACY_ASSESSMENT", hard_reject=False, risk_score=20,
        quality_score=80, confidence="HIGH", reject_reasons=(),
    )


def _holder(value: int = 20) -> dict:
    return {
        "returned_holders": value, "top5_concentration": 0.4,
        "top10_concentration": 0.6, "fresh_wallet_rate": 0.2,
        "synchronized_rate": 0.1, "synchronized_count": 2,
    }


def _developer(success: float = 0.7) -> dict:
    return {
        "chain": "sol", "address": "creator-a", "token_count": 10,
        "labeled_count": 8, "rug_rate": 0.1, "failure_rate": 0.2,
        "success_rate": success, "outcomes": {"RUG": 1, "SUCCESS": 7},
    }


def _binding(component: str, payload, observed: str | None, *, token: str = TOKEN):
    return SignalSourceBindingV1(
        "solana", "mainnet", token, observed, f"fixture:{component}", "v1",
        f"fixture:{component}:{observed or 'undated'}", payload,
    )


def _event(*, block: str, observed: str, suffix: str, token: str = TOKEN):
    raw = f"raw-{suffix}".encode()
    return CanonicalWalletEventV1(
        chain="sol", tx_hash=f"tx-{suffix}", event_index=0,
        block_timestamp_utc=block, wallet_address="wallet-a",
        token_address=token, event_type="BUY", token_amount=Decimal("10"),
        token_decimals=6, usd_value=Decimal("25"),
        source_identifier="fixture:activity/v1", source_event_id=f"source-{suffix}",
        raw_evidence_hash=evidence_hash(raw), observed_at_utc=observed,
    ), raw


def _trade(*, block: str, suffix: str, token: str = TOKEN):
    return CanonicalWalletTradeV1(
        "solana:mainnet", f"signature-{suffix}", "wallet-a", block, "BUY",
        CanonicalAssetAmountV1.from_raw(
            CanonicalAssetReferenceV1.token(token), 10, 0,
        ),
        CanonicalAssetAmountV1.from_raw(
            CanonicalAssetReferenceV1.token(OTHER_TOKEN), 20, 0,
        ),
        "1" * 64, "2" * 64, "fixture:wallet-rpc-trade/v1", "3" * 64,
    )


def _market_candidate(observed: str, *, liquidity: float, holder_count: int | None = 25):
    def value(item, unit, path):
        return ObservationValue.observed(
            item, unit=unit, source_path=path, observed_at=observed,
        )

    source = SourceObservation(
        f"market-{observed}-{liquidity}", "sol", TOKEN, observed,
        TOKEN_INFO_SOURCE_IDENTIFIER,
        {
            "liquidity_usd": value(liquidity, "USD", "$.liquidity"),
            "holder_count": (
                value(holder_count, "count", "$.holders")
                if holder_count is not None else ObservationValue.unknown(
                    unit="count", source_path="$.holders", observed_at=observed,
                )
            ),
            "price_usd": value(2.0, "USD", "$.price"),
            "market_cap_usd": value(1000.0, "USD", "$.market_cap"),
            "volume_24h_usd": value(100.0, "USD", "$.volume"),
            "volume_1h_usd": value(25.0, "USD", "$.volume_1h"),
            "buy_count_24h": value(3, "count", "$.buys"),
            "sell_count_24h": value(1, "count", "$.sells"),
            "swap_count_24h": value(4, "count", "$.swaps"),
        },
    )
    return fuse_observations((source,), fused_at_utc=observed)


@dataclass
class Stores:
    root: object
    history: SignalSourceHistoryStoreV1
    events: WalletEventStoreV1
    trades: CanonicalWalletTradeStoreV1
    fused: sqlite3.Connection

    @property
    def repositories(self):
        return SignalMaterializationRepositoriesV1(
            history=self.history, event_store=self.events,
            trade_store=self.trades, fused_connection=self.fused,
        )

    def close(self):
        self.history.close()
        self.events.close()
        self.trades.close()
        self.fused.close()


def _append(history, component, payload, observed, persisted=None):
    return append_signal_source_snapshot_v1(
        history, component=component,
        source=_binding(component, payload, observed),
        persisted_at_utc=persisted or observed,
    )


@pytest.fixture
def stores(tmp_path):
    value = Stores(
        tmp_path,
        SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3"),
        WalletEventStoreV1(tmp_path / "events.sqlite3"),
        CanonicalWalletTradeStoreV1(tmp_path / "trades.sqlite3"),
        open_fused_v1(tmp_path / "fused.sqlite3"),
    )
    _append(value.history, "wallet", _wallet(), T0)
    _append(value.history, "lineage", _lineage("ACTIVE", T0), T0)
    _append(value.history, "market_watch", _watch("DISCOVERY", T0), T0)
    _append(value.history, "security", _security(), T0)
    _append(value.history, "holder", _holder(), T0)
    _append(value.history, "developer", _developer(), T0)
    event, raw = _event(block=T0, observed=T0, suffix="old")
    value.events.append(event, raw)
    value.trades.append(_trade(block=T0, suffix="old"))
    with value.fused:
        append_fused_snapshot(value.fused, _market_candidate(T0, liquidity=200.0))
    yield value
    value.close()


def test_latest_at_or_before_and_explicit_wallet_token_linkage(stores):
    _append(stores.history, "wallet", _wallet(T2, rate=9000), T2)
    result = materialize_signal_sources_v1(
        identity=IDENTITY, evaluated_at_utc=T1, repositories=stores.repositories,
    )
    assert result.outcomes["wallet"].source.payload == _wallet()
    assert result.outcomes["wallet"].source.token_address == TOKEN
    missing = materialize_signal_sources_v1(
        identity=SignalEvaluationIdentityV1("solana", "mainnet", OTHER_TOKEN),
        evaluated_at_utc=T1, repositories=stores.repositories,
    )
    assert missing.outcomes["wallet"].status == "MISSING"


def test_future_source_from_broken_repository_is_rejected_by_central_guard(stores):
    _append(stores.history, "wallet", _wallet(T2, rate=9000), T2)
    future = stores.history.latest_at_or_before(
        component="wallet", chain="solana", network="mainnet",
        token_address=TOKEN, evaluated_at_utc=T2,
    )

    class BrokenHistory:
        def latest_at_or_before(self, **_kwargs):
            return future

    outcome = materialize_signal_sources_v1(
        identity=IDENTITY, evaluated_at_utc=T1,
        repositories=replace(stores.repositories, history=BrokenHistory()),
    ).outcomes["wallet"]
    assert outcome.status == "INVALID"
    assert outcome.reason == "FUTURE_SOURCE_REJECTED"
    assert outcome.point_in_time_rejections == 1


def test_history_repository_identity_mismatch_is_invalid_not_attached(stores):
    record = stores.history.latest_at_or_before(
        component="wallet", chain="solana", network="mainnet",
        token_address=TOKEN, evaluated_at_utc=T1,
    )

    class BrokenHistory:
        def latest_at_or_before(self, **_kwargs):
            return replace(record, token_address=OTHER_TOKEN)

    outcome = materialize_signal_sources_v1(
        identity=IDENTITY, evaluated_at_utc=T1,
        repositories=replace(stores.repositories, history=BrokenHistory()),
    ).outcomes["wallet"]
    assert outcome.status == "INVALID"
    assert outcome.reason == "SOURCE_IDENTITY_MISMATCH"
    assert outcome.source is None


def test_historical_result_is_unchanged_after_future_inserts(stores):
    before = materialize_and_fuse_v1(
        identity=IDENTITY, evaluated_at_utc=T1, evaluation_id="historical-t1",
        repositories=stores.repositories,
    )
    _append(stores.history, "wallet", _wallet(T2, rate=9000), T2)
    _append(stores.history, "lineage", _lineage("AMBIGUOUS", T2), T2)
    _append(stores.history, "market_watch", _watch("CANONICAL_TRADE", T2), T2)
    _append(stores.history, "security", _security(), T2)
    _append(stores.history, "holder", _holder(99), T2)
    _append(stores.history, "developer", _developer(0.9), T2)
    event, raw = _event(block=T2, observed=T2, suffix="future")
    stores.events.append(event, raw)
    stores.trades.append(_trade(block=T2, suffix="future"))
    with stores.fused:
        append_fused_snapshot(stores.fused, _market_candidate(T2, liquidity=999.0))
    after = materialize_and_fuse_v1(
        identity=IDENTITY, evaluated_at_utc=T1, evaluation_id="historical-t1",
        repositories=stores.repositories,
    )
    assert before.materialization.materialization_digest == after.materialization.materialization_digest
    assert before.binding.fusion_input.input_digest == after.binding.fusion_input.input_digest
    assert before.fusion.provenance.result_digest == after.fusion.provenance.result_digest
    assert after.materialization.point_in_time_rejection_count == 0


def test_lineage_and_market_watch_reconstruct_state_at_evaluation_time(stores):
    _append(stores.history, "lineage", _lineage("AMBIGUOUS", T2), T2)
    _append(stores.history, "market_watch", _watch("CANONICAL_TRADE", T2), T2)
    lineage_before = materialize_lineage_v1(
        stores.history, identity=IDENTITY, evaluated_at_utc=T1,
    )
    lineage_after = materialize_lineage_v1(
        stores.history, identity=IDENTITY, evaluated_at_utc=T2,
    )
    watch_before = materialize_market_watch_v1(
        stores.history, identity=IDENTITY, evaluated_at_utc=T1,
    )
    watch_after = materialize_market_watch_v1(
        stores.history, identity=IDENTITY, evaluated_at_utc=T2,
    )
    assert lineage_before.source.payload[0].state == "ACTIVE"
    assert lineage_after.source.payload[0].state == "AMBIGUOUS"
    assert watch_before.source.payload[0].trigger_type == "DISCOVERY"
    assert watch_after.source.payload[0].trigger_type == "CANONICAL_TRADE"


def test_activity_trades_and_market_snapshot_are_filtered_at_t(stores):
    event, raw = _event(block=T2, observed=T2, suffix="future")
    stores.events.append(event, raw)
    stores.trades.append(_trade(block=T2, suffix="future"))
    with stores.fused:
        append_fused_snapshot(stores.fused, _market_candidate(T2, liquidity=999.0))
    result = materialize_signal_sources_v1(
        identity=IDENTITY, evaluated_at_utc=T1, repositories=stores.repositories,
    )
    activity = result.outcomes["activity"].source.payload
    assert len(activity) == 2
    assert all(row.block_timestamp_utc == "2026-10-14T11:00:00.000000Z" for row in activity)
    assert result.outcomes["market"].source.payload.features["liquidity_usd"].value == 200.0
    assert result.outcomes["liquidity"].source.payload.features["liquidity_usd"].value == 200.0


def test_activity_observed_after_t_is_rejected_even_if_event_time_is_old(stores):
    event, raw = _event(block=T0, observed=T2, suffix="late-observation")
    stores.events.append(event, raw)
    result = materialize_signal_sources_v1(
        identity=IDENTITY, evaluated_at_utc=T1, repositories=stores.repositories,
    )
    assert result.outcomes["activity"].point_in_time_rejections == 1
    assert len(result.outcomes["activity"].source.payload) == 2


def test_security_without_reliable_timestamp_is_invalid(tmp_path):
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _append(history, "security", _security(), None, persisted=T0)
        outcome = materialize_signal_sources_v1(
            identity=IDENTITY, evaluated_at_utc=T1,
            repositories=SignalMaterializationRepositoriesV1(history=history),
        ).outcomes["security"]
    assert outcome.status == "INVALID"
    assert outcome.reason == "SOURCE_TIMESTAMP_MISSING_OR_INVALID"


def test_holder_and_developer_require_history_for_historical_evaluation(stores):
    result = materialize_signal_sources_v1(
        identity=IDENTITY, evaluated_at_utc=T1, repositories=stores.repositories,
    )
    assert result.outcomes["holder"].source.payload["returned_holders"] == 20
    assert result.outcomes["developer"].source.payload["success_rate"] == 0.7
    missing = materialize_signal_sources_v1(
        identity=IDENTITY, evaluated_at_utc=T1,
        repositories=SignalMaterializationRepositoriesV1(),
    )
    assert missing.outcomes["holder"].status == "MISSING"
    assert missing.outcomes["developer"].status == "MISSING"


def test_migration_is_missing_without_explicit_durable_result(stores):
    outcome = materialize_signal_sources_v1(
        identity=IDENTITY, evaluated_at_utc=T1, repositories=stores.repositories,
    ).outcomes["migration"]
    assert outcome.status == "MISSING"
    assert outcome.reason == "CME_RUNTIME_SOURCE_UNAVAILABLE"


def test_explicit_migration_identity_and_time_fail_closed(stores):
    payload = ({
        "chain": "sol", "source_token": OTHER_TOKEN, "destination_token": TOKEN,
        "wallet_count": 1, "capital_usd": 10, "confidence": 0.8,
        "window_start": T0,
    },)
    source = _binding("migration", payload, T2)
    future = materialize_signal_sources_v1(
        identity=IDENTITY, evaluated_at_utc=T1,
        repositories=replace(
            stores.repositories, explicit_migration=source,
            explicit_migration_persisted_at_utc=T2,
        ),
    )
    assert future.outcomes["migration"].status == "INVALID"
    assert future.outcomes["migration"].point_in_time_rejections == 1
    mismatched = replace(source, token_address=OTHER_TOKEN, observed_at_utc=T0)
    wrong = materialize_signal_sources_v1(
        identity=IDENTITY, evaluated_at_utc=T1,
        repositories=replace(
            stores.repositories, explicit_migration=mismatched,
            explicit_migration_persisted_at_utc=T0,
        ),
    )
    assert wrong.outcomes["migration"].reason == "EXPLICIT_CME_IDENTITY_MISMATCH"


def test_robinhood_lineage_is_not_applicable():
    result = materialize_signal_sources_v1(
        identity=SignalEvaluationIdentityV1("robinhood", "mainnet", "RH:TOKEN"),
        evaluated_at_utc=T1,
    )
    assert result.outcomes["lineage"].status == "NOT_APPLICABLE"


def test_history_is_append_only_and_has_point_in_time_index(stores):
    indexes = {row[1] for row in stores.history._connection.execute(
        "PRAGMA index_list(signal_source_history_v1)"
    )}
    assert "ssh_component_identity_time" in indexes
    with pytest.raises(sqlite3.IntegrityError):
        stores.history._connection.execute(
            "UPDATE signal_source_history_v1 SET token_address=?", (OTHER_TOKEN,),
        )
    with pytest.raises(sqlite3.IntegrityError):
        stores.history._connection.execute("DELETE FROM signal_source_history_v1")


def test_restart_preserves_materialization_input_and_result_digests(stores):
    before = materialize_and_fuse_v1(
        identity=IDENTITY, evaluated_at_utc=T1, evaluation_id="restart-t1",
        repositories=stores.repositories,
    )
    root = stores.root
    stores.close()
    history = SignalSourceHistoryReaderV1(root / "history.sqlite3")
    events = WalletEventStoreV1(root / "events.sqlite3")
    trades = CanonicalWalletTradeStoreV1(root / "trades.sqlite3")
    fused = open_fused_v1(root / "fused.sqlite3")
    try:
        after = materialize_and_fuse_v1(
            identity=IDENTITY, evaluated_at_utc=T1, evaluation_id="restart-t1",
            repositories=SignalMaterializationRepositoriesV1(
                history=history, event_store=events, trade_store=trades,
                fused_connection=fused,
            ),
        )
    finally:
        history.close()
        events.close()
        trades.close()
        fused.close()
        stores.history = SignalSourceHistoryStoreV1(root / "history.sqlite3")
        stores.events = WalletEventStoreV1(root / "events.sqlite3")
        stores.trades = CanonicalWalletTradeStoreV1(root / "trades.sqlite3")
        stores.fused = open_fused_v1(root / "fused.sqlite3")
    assert before.materialization.materialization_digest == after.materialization.materialization_digest
    assert before.binding.fusion_input.input_digest == after.binding.fusion_input.input_digest
    assert before.fusion.provenance.result_digest == after.fusion.provenance.result_digest


def test_history_row_insertion_order_does_not_change_selection(tmp_path):
    paths = (tmp_path / "one.sqlite3", tmp_path / "two.sqlite3")
    histories = [SignalSourceHistoryStoreV1(path) for path in paths]
    try:
        for history, rows in zip(histories, ((T0, T2), (T2, T0)), strict=True):
            for observed in rows:
                _append(
                    history, "wallet", _wallet(observed, rate=5000 if observed == T0 else 9000),
                    observed,
                )
        one = materialize_signal_sources_v1(
            identity=IDENTITY, evaluated_at_utc=T1,
            repositories=SignalMaterializationRepositoriesV1(history=histories[0]),
        )
        two = materialize_signal_sources_v1(
            identity=IDENTITY, evaluated_at_utc=T1,
            repositories=SignalMaterializationRepositoriesV1(history=histories[1]),
        )
        assert one.outcomes["wallet"].source.digest == two.outcomes["wallet"].source.digest
        assert one.materialization_digest == two.materialization_digest
    finally:
        for history in histories:
            history.close()


def test_source_sequence_order_is_canonical_in_history_digest(tmp_path):
    profiles = (
        _wallet()[0],
        replace(_wallet()[0], wallet_address="wallet-b"),
    )
    histories = [
        SignalSourceHistoryStoreV1(tmp_path / "ordered.sqlite3"),
        SignalSourceHistoryStoreV1(tmp_path / "reversed.sqlite3"),
    ]
    try:
        _append(histories[0], "wallet", profiles, T0)
        _append(histories[1], "wallet", tuple(reversed(profiles)), T0)
        results = [
            materialize_signal_sources_v1(
                identity=IDENTITY, evaluated_at_utc=T1,
                repositories=SignalMaterializationRepositoriesV1(history=history),
            )
            for history in histories
        ]
        assert results[0].outcomes["wallet"].source.digest == results[1].outcomes["wallet"].source.digest
        assert results[0].materialization_digest == results[1].materialization_digest
    finally:
        for history in histories:
            history.close()


def test_materialization_latency_is_not_semantic(stores):
    one = materialize_signal_sources_v1(
        identity=IDENTITY, evaluated_at_utc=T1, repositories=stores.repositories,
    )
    two = materialize_signal_sources_v1(
        identity=IDENTITY, evaluated_at_utc=T1, repositories=stores.repositories,
    )
    assert one.materialization_digest == two.materialization_digest
    changed_latency = replace(one, materialization_latency_ms=one.materialization_latency_ms + 99)
    assert changed_latency.materialization_digest == one.materialization_digest
    assert changed_latency.calculated_materialization_digest == one.materialization_digest


def test_full_materialize_bind_fuse_pipeline_is_exact_and_honest(stores):
    result = materialize_and_fuse_v1(
        identity=IDENTITY, evaluated_at_utc=T1, evaluation_id="pipeline-t1",
        token_symbol="TOKEN", repositories=stores.repositories,
    )
    usable = set(result.materialization.available_sources) | set(
        result.materialization.stale_sources
    )
    assert {"wallet", "lineage", "activity", "market", "liquidity"} <= usable
    assert result.materialization.missing_sources == ("migration",)
    assert result.binding.fusion_input.input_digest == result.fusion.provenance.input_digest
    assert result.fusion.provenance.result_digest == result.fusion.calculated_result_digest
    assert result.materialization.sources.liquidity is not result.materialization.sources.market
    assert result.materialization.sources.liquidity.payload == result.materialization.sources.market.payload


def test_history_reader_materialization_is_read_only(tmp_path):
    path = tmp_path / "history.sqlite3"
    with SignalSourceHistoryStoreV1(path) as history:
        _append(history, "wallet", _wallet(), T0)
    before = path.read_bytes()
    with SignalSourceHistoryReaderV1(path) as reader:
        materialize_signal_sources_v1(
            identity=IDENTITY, evaluated_at_utc=T1,
            repositories=SignalMaterializationRepositoriesV1(history=reader),
        )
    assert path.read_bytes() == before


def test_activity_metrics_are_partial_and_distinct_from_market(tmp_path):
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _append(history, "activity", {
            "buy_count_24h": 9, "sell_count_24h": 3,
            "swap_count_24h": 12, "volume_1h_usd": 250.0,
            "volume_24h_usd": 1000.0,
        }, T1)
        result = materialize_and_fuse_v1(
            identity=IDENTITY, evaluated_at_utc=T1,
            evaluation_id="activity-metrics",
            repositories=SignalMaterializationRepositoriesV1(history=history),
        )
    component = result.fusion.components["activity"]
    assert component.coverage_status == "PARTIAL"
    assert component.score is None
    assert component.feature_values["swap_count_24h"]["value"] == 12
    assert "volume_24h_usd" in component.feature_values
    assert result.fusion.market_score is None


def test_holder_count_is_real_partial_evidence_not_zero(tmp_path):
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _append(history, "holder", {"holder_count": 42}, T0)
        result = materialize_and_fuse_v1(
            identity=IDENTITY, evaluated_at_utc=T1,
            evaluation_id="holder-count",
            repositories=SignalMaterializationRepositoriesV1(history=history),
        )
    component = result.fusion.components["holder"]
    assert component.coverage_status == "PARTIAL"
    assert component.score is None
    assert component.feature_values["holder_count"]["value"] == 42


def test_fused_activity_and_holder_are_projected_at_t_without_source_mutation(tmp_path):
    path = tmp_path / "fused.sqlite3"
    fused = open_fused_v1(path)
    try:
        with fused:
            old = _market_candidate(T0, liquidity=200.0, holder_count=25)
            future = _market_candidate(T2, liquidity=999.0, holder_count=99)
            append_fused_snapshot(fused, old)
            append_fused_snapshot(fused, future)
        before = path.read_bytes()
        result = materialize_and_fuse_v1(
            identity=IDENTITY, evaluated_at_utc=T1,
            evaluation_id="fused-metrics-at-t",
            repositories=SignalMaterializationRepositoriesV1(
                fused_connection=fused,
            ),
        )
        activity = result.materialization.outcomes["activity"]
        holder = result.materialization.outcomes["holder"]
        assert activity.source.payload == {
            "buy_count_24h": 3, "sell_count_24h": 1,
            "swap_count_24h": 4, "volume_1h_usd": 25.0,
            "volume_24h_usd": 100.0,
        }
        assert holder.source.payload == {"holder_count": 25}
        assert activity.source_record_id == old.snapshot.identity.snapshot_id
        assert holder.source_record_id == old.snapshot.identity.snapshot_id
        assert activity.source_persisted_at_utc <= T1
        assert holder.source_persisted_at_utc <= T1
        assert path.read_bytes() == before
    finally:
        fused.close()


def test_unknown_fused_holder_remains_missing_not_zero(tmp_path):
    fused = open_fused_v1(tmp_path / "fused.sqlite3")
    try:
        with fused:
            append_fused_snapshot(
                fused, _market_candidate(T0, liquidity=200.0, holder_count=None),
            )
        result = materialize_and_fuse_v1(
            identity=IDENTITY, evaluated_at_utc=T1,
            evaluation_id="unknown-holder",
            repositories=SignalMaterializationRepositoriesV1(
                fused_connection=fused,
            ),
        )
        assert result.materialization.outcomes["holder"].status == "MISSING"
        assert result.fusion.components["holder"].score is None
        holder_score = result.fusion.components["holder"].feature_values["holder_score"]
        assert holder_score["value"] is None
        assert holder_score["status"] == "MISSING"
    finally:
        fused.close()


def test_migration_history_binding_is_point_in_time(tmp_path):
    payload = ({
        "chain": "solana", "source_token": OTHER_TOKEN,
        "destination_token": TOKEN, "wallet_count": 3,
        "capital_usd": 125.0, "confidence": 0.7,
        "window_start": "2026-10-14T10:30:00Z",
        "window_end": T0,
    },)
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _append(history, "migration", payload, T0)
        result = materialize_and_fuse_v1(
            identity=IDENTITY, evaluated_at_utc=T1,
            evaluation_id="migration-history",
            repositories=SignalMaterializationRepositoriesV1(history=history),
        )
    assert result.materialization.outcomes["migration"].status == "CONNECTED"
    assert result.fusion.migration_score == pytest.approx(0.7)


def test_malformed_activity_metrics_fail_closed(tmp_path):
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _append(history, "activity", {"swap_count_24h": -1}, T0)
        result = materialize_and_fuse_v1(
            identity=IDENTITY, evaluated_at_utc=T1,
            evaluation_id="bad-activity",
            repositories=SignalMaterializationRepositoriesV1(history=history),
        )
    assert result.fusion.activity_score is None
    assert result.fusion.components["activity"].coverage_status == "INVALID"


def test_security_evidence_cannot_cross_chain_identity():
    with pytest.raises(SignalSourceIdentityError):
        adapt_security_signals_v1(
            _binding("security", _security(), T0),
            identity=SignalEvaluationIdentityV1(
                "robinhood", "mainnet", "0x1111111111111111111111111111111111111111",
            ),
            evaluated_at_utc=T1,
        )
