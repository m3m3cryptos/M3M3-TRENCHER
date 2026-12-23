from __future__ import annotations

from decimal import Decimal
import hashlib
import json
from pathlib import Path
import sqlite3
import threading
import time
from unittest.mock import patch

import pytest

import m3m3.campaign.shadow_decision_runtime_v1 as runtime_module
from m3m3.campaign.durable_decision_intake_bridge_v1 import (
    DurableDecisionIntakeBridgeV1,
    _atomic_jsonl,
    assert_intake_bridge_import_surface_safe_v1,
    assert_no_forbidden_decision_intake_capability_v1,
    validate_decision_intake_root_v1,
)
from m3m3.campaign.shadow_decision_runtime_v1 import (
    ShadowDecisionRuntimeConfigV1, ShadowDecisionRuntimeV1,
    _JsonRiskContextProviderV1, _JsonlTriggerSourceV1,
)
from m3m3.data_contract.observation import ObservationValue
from m3m3.decision.adapters.common_v1 import SignalSourceBindingV1
from m3m3.decision.intake_bridge_contract_v1 import (
    DurableDecisionIntakePolicyV1, DurableDecisionIntakeSourcePathsV1,
    ShadowRiskSeedV1,
)
from m3m3.decision.materializers.common_v1 import append_signal_source_snapshot_v1
from m3m3.decision.materializers.signal_materialization_v1 import (
    SignalMaterializationRepositoriesV1,
)
from m3m3.decision.risk_contract_v1 import MoneyValueV1, PortfolioRiskContextV1
from m3m3.decision.shadow_decision_runtime_contract_v1 import (
    ShadowDecisionRuntimeSafetyErrorV1, ShadowDecisionTriggerKindV1,
    ShadowDecisionTriggerV1,
)
from m3m3.decision.signal_contract_v1 import canonical_digest, parse_utc as _parse_utc
from m3m3.events.canonical_trade_v1 import (
    CanonicalAssetAmountV1, CanonicalAssetReferenceV1, CanonicalWalletTradeV1,
)
from m3m3.events.targeted_market_watch_v1 import (
    TargetedMarketWatchTriggerV1, TargetedMarketWatchV1,
)
from m3m3.events.wallet_v1 import CanonicalWalletEventV1, evidence_hash
from m3m3.fusion.v1 import TOKEN_INFO_SOURCE_IDENTIFIER, SourceObservation, fuse_observations
from m3m3.risk.contracts import RiskAssessment
from m3m3.storage.canonical_wallet_trade_v1 import CanonicalWalletTradeStoreV1
from m3m3.storage.fused_v1 import append_fused_snapshot, open_fused_v1
from m3m3.storage.live_downstream_lineage_v1 import LiveTokenLineageWatchStoreV1
from m3m3.storage.signal_source_history_v1 import (
    SignalSourceHistoryReaderV1, SignalSourceHistoryStoreV1,
)
from m3m3.storage.targeted_market_watch_v1 import TargetedMarketWatchStoreV1
from m3m3.storage.wallet_events_v1 import WalletEventStoreV1


T0 = "2026-10-14T10:00:00Z"
T1 = "2026-10-14T11:00:00Z"
T2 = "2026-10-14T12:00:00Z"
T3 = "2026-10-16T00:00:00Z"
FUTURE = "2026-10-17T00:00:00Z"
TOKEN = "So11111111111111111111111111111111111111112"
OTHER = "USDc111111111111111111111111111111111111111"
HEAD = "c754ce7fbac37aefe031b9628acc00cb63ca0e06"


def _event(index: int, observed: str, token: str = TOKEN):
    raw = f"event-{index}-{observed}-{token}".encode()
    return CanonicalWalletEventV1(
        chain="sol", tx_hash=f"signature-{index}", event_index=index,
        wallet_address="wallet-a", token_address=token,
        block_timestamp_utc=observed, observed_at_utc=observed,
        event_type="BUY", token_amount=Decimal("10"), token_decimals=6,
        source_identifier="fixture:wallet/v1", source_event_id=f"source-{index}",
        raw_evidence_hash=evidence_hash(raw), usd_value=Decimal("20"),
    ), raw


def _trade(index: int = 1, observed: str = T1, token: str = TOKEN):
    marker = f"{index:064x}"
    return CanonicalWalletTradeV1(
        "solana:mainnet", f"trade-signature-{index}", "wallet-a", observed, "BUY",
        CanonicalAssetAmountV1.from_raw(
            CanonicalAssetReferenceV1.token(token), 10_000_000, 6,
        ),
        CanonicalAssetAmountV1.from_raw(
            CanonicalAssetReferenceV1.token(OTHER), 20_000_000, 6,
        ), marker, marker, "fixture:trade/v1", marker,
    )


def _snapshot(observed: str, *, price: float = 2.0, liquidity: float = 100_000.0):
    def value(item, unit, path):
        return ObservationValue.observed(
            item, unit=unit, source_path=path, observed_at=observed,
        )

    source = SourceObservation(
        hashlib.sha256(f"{observed}:{price}:{liquidity}".encode()).hexdigest(),
        "SOL", TOKEN, observed, TOKEN_INFO_SOURCE_IDENTIFIER,
        {
            "liquidity_usd": value(liquidity, "USD", "$.liquidity"),
            "holder_count": value(100, "count", "$.holders"),
            "price_usd": value(price, "USD", "$.price"),
            "market_cap_usd": value(500_000.0, "USD", "$.market_cap"),
            "volume_24h_usd": value(50_000.0, "USD", "$.volume"),
            "buy_count_24h": value(30, "count", "$.buys"),
            "sell_count_24h": value(10, "count", "$.sells"),
            "swap_count_24h": value(40, "count", "$.swaps"),
        },
    )
    return fuse_observations((source,), fused_at_utc=observed)


def _risk_seed():
    return ShadowRiskSeedV1(
        kill_switch_enabled=False,
        portfolio=PortfolioRiskContextV1(
            MoneyValueV1("100000", "USD"), MoneyValueV1("100000", "USD"),
            MoneyValueV1("10000", "USD"), MoneyValueV1("0", "USD"),
            MoneyValueV1("0", "USD"),
        ),
        requested_exposure=MoneyValueV1("1000", "USD"),
        current_token_exposure=MoneyValueV1("0", "USD"),
        position_exists=False,
    )


def _create_sources(root: Path, *, event_count: int = 1, reverse: bool = False):
    root.mkdir(parents=True, exist_ok=True)
    paths = {
        "events": root / "events.sqlite3", "trades": root / "trades.sqlite3",
        "watches": root / "watches.sqlite3", "lineage": root / "lineage.sqlite3",
        "fused": root / "fused.sqlite3", "history": root / "history.sqlite3",
    }
    event_rows = [_event(index, T0) for index in range(event_count)]
    if reverse:
        event_rows.reverse()
    with WalletEventStoreV1(paths["events"]) as store:
        for event, raw in event_rows:
            store.append(event, raw)
    trade = _trade()
    with CanonicalWalletTradeStoreV1(paths["trades"]) as store:
        store.append(trade)
    watch = TargetedMarketWatchV1(
        "solana:mainnet", CanonicalAssetReferenceV1.token(TOKEN),
        "CANONICAL_TRADE", trade.event_id, T1, T1,
        "2026-10-20T00:00:00Z", 60, "ACTIVE", None, None, T1, 0, 0,
    )
    trigger = TargetedMarketWatchTriggerV1(
        watch.watch_id, "CANONICAL_TRADE", trade.event_id, T1, T1,
    )
    with TargetedMarketWatchStoreV1(paths["watches"]) as store:
        store.register(watch, trigger, max_active_watches=10)
    with LiveTokenLineageWatchStoreV1(paths["lineage"]) as store:
        lineage = store.register_root_buy(trade, now_utc=T1)
        with patch(
            "m3m3.storage.functional_effect_receipt_v1._now_utc",
            return_value=T2,
        ):
            store.set_lineage_state(
                lineage.lineage_id, "AMBIGUOUS", ("FIXTURE_AMBIGUOUS",),
                source_signature=trade.tx_hash,
                source_wallets=(trade.wallet_address,),
            )
    fused = open_fused_v1(paths["fused"])
    try:
        with fused:
            append_fused_snapshot(fused, _snapshot(T2))
    finally:
        fused.close()
    with SignalSourceHistoryStoreV1(paths["history"]) as history:
        security = RiskAssessment(
            status="LEGACY_ASSESSMENT", hard_reject=False, risk_score=20,
            quality_score=80, confidence="HIGH", reject_reasons=(),
        )
        append_signal_source_snapshot_v1(
            history, component="security",
            source=SignalSourceBindingV1(
                "solana", "mainnet", TOKEN, T0, "fixture:security", "v1",
                "security-a", security,
            ), persisted_at_utc=T0,
        )
    return paths


def _source_paths(paths):
    return DurableDecisionIntakeSourcePathsV1(
        canonical_events=paths["events"], canonical_trades=paths["trades"],
        market_watches=paths["watches"], lineage=paths["lineage"],
        fused_snapshots=paths["fused"], source_history=paths["history"],
    )


def _bridge(root, paths, **kwargs):
    return DurableDecisionIntakeBridgeV1(
        root=root, sources=_source_paths(paths), chain="solana", network="mainnet",
        allow_test_root=True, code_head=HEAD, **kwargs,
    )


def test_full_offline_intake_is_deterministic_and_source_dbs_are_unchanged(tmp_path):
    paths = _create_sources(tmp_path / "sources")
    before = {name: path.read_bytes() for name, path in paths.items()}
    with _bridge(tmp_path / "bridge", paths, risk_seed=_risk_seed()) as bridge:
        telemetry = bridge.process_cycle(evaluated_at_utc=T3)
        trigger_rows = [json.loads(row) for row in bridge.paths.trigger_jsonl.read_text().splitlines()]
        report = json.loads(bridge.paths.report.read_text())
        assert telemetry["backlog"] == 0
        assert {row["trigger_kind"] for row in trigger_rows} == {
            "ACTIVITY", "CANONICAL_TRADE", "MARKET_WATCH_TRIGGER",
            "LINEAGE_TRANSITION", "MARKET_SNAPSHOT", "LIQUIDITY_SNAPSHOT",
            "SOURCE_UPDATE",
        }
        assert report["trigger_count"] == 7
        assert report["risk_contexts_complete"] == 7
        assert report["expected_defer_reasons"] == [
            "expected_price_impact_bps", "expected_slippage_bps",
            "fee_or_gas_estimate", "liquidity",
            "liquidity_snapshot_freshness", "market_snapshot_freshness",
            "quote_observed_at",
        ]
    assert {name: path.read_bytes() for name, path in paths.items()} == before


def test_processed_fused_rows_are_counted_without_redecoding(tmp_path):
    import m3m3.campaign.durable_decision_intake_bridge_v1 as bridge_module

    paths = _create_sources(tmp_path / "sources")
    decoded = 0
    original = bridge_module.fused_snapshot_candidate_from_payloads

    def counted(*args, **kwargs):
        nonlocal decoded
        decoded += 1
        return original(*args, **kwargs)

    with _bridge(tmp_path / "bridge", paths) as bridge, patch.object(
        bridge_module, "fused_snapshot_candidate_from_payloads", counted,
    ):
        first = bridge.process_cycle(evaluated_at_utc=T3)
        first_decoded = decoded
        second = bridge.process_cycle(evaluated_at_utc=T3)
        assert first_decoded >= 1
        assert decoded == first_decoded
        assert second["rows_scanned_by_source"] == first["rows_scanned_by_source"]
        assert second["triggers_emitted"] == 0
        assert second["backlog"] == 0


class _RecordingConnection:
    def __init__(self, connection):
        self.connection = connection
        self.calls = []

    def execute(self, sql, parameters=()):
        self.calls.append((sql, parameters))
        return self.connection.execute(sql, parameters)


@pytest.mark.parametrize("full_scan", [False, True])
def test_source_history_receipt_waits_for_an_open_boundary(tmp_path, full_scan):
    from m3m3.decision.materializers.codecs_v1 import encode_signal_source_payload_v1
    from m3m3.decision.signal_contract_v1 import canonical_utc

    path = tmp_path / "acquired.sqlite3"
    with SignalSourceHistoryStoreV1(path) as producer, DurableDecisionIntakeBridgeV1(
        root=tmp_path / "bridge", chain="solana", network="mainnet", code_head=HEAD, allow_test_root=True,
        sources=DurableDecisionIntakeSourcePathsV1(source_history=path), _full_scan_reference=full_scan,
    ) as bridge:
        bridge.process_cycle(evaluated_at_utc=T2)
        payload = encode_signal_source_payload_v1("activity", {"buy_count_24h": 7})
        payload["producer_available_at_utc"] = canonical_utc(T1)
        producer_id = producer.append(component="activity", chain="solana", network="mainnet", token_address=TOKEN,
                                      source_name="fixture:activity", source_version="v1", source_identity="source",
                                      observed_at_utc=T0, persisted_at_utc=T1, payload=payload)
        bridge.process_cycle(evaluated_at_utc=T2)
        assert not bridge.state.ordered_triggers()
        bridge.process_cycle(evaluated_at_utc=T3)
        trigger, = bridge.state.ordered_triggers()
        assert trigger.evaluated_at_utc == canonical_utc(T3)
        record = bridge.history.latest_at_or_before(component="activity", chain="solana", network="mainnet",
                                                    token_address=TOKEN, evaluated_at_utc=T3)
        assert (record.observed_at_utc, record.persisted_at_utc) == (canonical_utc(T0), canonical_utc(T3))
        assert record.record_id != producer_id and record.payload == payload


def test_risk_fused_lookup_uses_the_identity_time_index(tmp_path):
    from m3m3.decision.intake_bridge_contract_v1 import DecisionIntakeSourceV1

    paths = _create_sources(tmp_path / "sources")
    with _bridge(tmp_path / "bridge", paths) as bridge:
        bridge.process_cycle(evaluated_at_utc=T3)
        source = DecisionIntakeSourceV1.FUSED_SNAPSHOTS
        connection = bridge._connections[source]
        recorder = _RecordingConnection(connection)
        bridge._connections[source] = recorder
        try:
            assert bridge._latest_fused_at_or_before(TOKEN, T3) is not None
        finally:
            bridge._connections[source] = connection
        sql, parameters = recorder.calls[-1]
        plan = " ".join(
            str(row[-1]) for row in connection.execute(
                f"EXPLAIN QUERY PLAN {sql}", parameters,
            )
        )
        assert "idx_fused_v1_snapshots_identity_time" in plan


def test_exact_reprocessing_and_restart_are_idempotent(tmp_path):
    paths = _create_sources(tmp_path / "sources")
    root = tmp_path / "bridge"
    with _bridge(root, paths) as bridge:
        first = bridge.process_cycle(evaluated_at_utc=T3)
        count = first["triggers"]
        second = bridge.process_cycle(evaluated_at_utc=T3)
        assert second["triggers_emitted"] == 0
        assert second["triggers"] == count
    with _bridge(root, paths) as bridge:
        third = bridge.process_cycle(evaluated_at_utc=T3)
        assert third["triggers_emitted"] == 0
        assert third["triggers"] == count
        assert not bridge.paths.writer_lock.parent.joinpath("missing").exists()
    assert not (root / "process" / "bridge.writer.lock").exists()


def test_final_frontier_freeze_never_reads_or_admits_mutable_sources(
    tmp_path, monkeypatch,
):
    paths = _create_sources(tmp_path / "sources")
    root = tmp_path / "bridge"
    with _bridge(root, paths) as bridge:
        first = bridge.process_cycle(evaluated_at_utc=T3)
        count = first["triggers"]
        monkeypatch.setattr(
            bridge, "_load_candidates",
            lambda: (_ for _ in ()).throw(AssertionError("source read during freeze")),
        )
        frozen = bridge.freeze_existing_publication_frontier(
            evaluated_at_utc=T3,
        )
        assert frozen["source_admissions"] == 0
        assert frozen["before_count"] == count
        assert frozen["after_count"] == count
        assert bridge.state.stats()["trigger_count"] == count


def test_future_rows_wait_and_late_arrivals_use_durable_cycle_boundary(tmp_path):
    paths = _create_sources(tmp_path / "sources", event_count=0)
    root = tmp_path / "bridge"
    with WalletEventStoreV1(paths["events"]) as store:
        future, raw = _event(9, FUTURE)
        store.append(future, raw)
    with _bridge(root, paths) as bridge:
        bridge.process_cycle(evaluated_at_utc=T3)
        first_frontier = bridge.state.publication_frontier()
        assert first_frontier is not None
        assert not any(
            trigger.trigger_identity.startswith("CANONICAL_EVENTS")
            for trigger in bridge.state.ordered_triggers()
        )
    late, raw = _event(8, T0)
    with WalletEventStoreV1(paths["events"]) as store:
        store.append(late, raw)
    boundary = "2026-10-16T01:00:00Z"
    with _bridge(root, paths) as bridge:
        bridge.process_cycle(evaluated_at_utc=boundary)
        second_frontier = bridge.state.publication_frontier()
        trigger = next(
            row for row in bridge.state.ordered_triggers()
            if row.trigger_identity.startswith("CANONICAL_EVENTS")
        )
        assert trigger.evaluated_at_utc == "2026-10-16T01:00:00.000000Z"
        assert bridge.state.watermark("CANONICAL_EVENTS")["last_event_at_utc"] == T0.replace(
            "Z", ".000000Z"
        )
        assert second_frontier["durable_trigger_count"] == (
            first_frontier["durable_trigger_count"] + 1
        )
        assert second_frontier["closed_through_utc"] == boundary.replace(
            "Z", ".000000Z"
        )
        source_frontier = _JsonlTriggerSourceV1(
            root / "triggers.jsonl"
        ).publication_frontier()
        assert source_frontier["identity_digest"] == second_frontier["identity_digest"]
        assert source_frontier["trigger_ids"] == second_frontier["trigger_ids"]


def test_backpressure_pauses_without_advancing_watermarks(tmp_path):
    paths = _create_sources(tmp_path / "sources")
    policy = DurableDecisionIntakePolicyV1(downstream_pending_limit=1)
    with _bridge(tmp_path / "bridge", paths, policy=policy) as bridge:
        snapshot = bridge.process_cycle(evaluated_at_utc=T3, downstream_pending=1)
        assert snapshot["intake_paused"] is True
        assert snapshot["triggers"] == 0
        assert bridge.state.stats()["processed_rows"] == 0
        assert all(not row["bootstrap_complete"] for row in snapshot["watermarks"])


def test_bounded_source_batches_preserve_fairness(tmp_path):
    paths = _create_sources(tmp_path / "sources", event_count=5)
    policy = DurableDecisionIntakePolicyV1(batch_per_source=1, max_rows_per_cycle=2)
    with _bridge(tmp_path / "bridge", paths, policy=policy) as bridge:
        snapshot = bridge.process_cycle(evaluated_at_utc=T3)
        processed = bridge.state.stats()["processed_by_source"]
        assert snapshot["rows_selected"] == 2
        assert processed["CANONICAL_EVENTS"] == 1
        assert len(processed) == 2
        assert snapshot["backlog"] > 0


def test_physical_order_does_not_change_trigger_set_or_order(tmp_path):
    left = _create_sources(tmp_path / "left", event_count=4, reverse=False)
    right = _create_sources(tmp_path / "right", event_count=4, reverse=True)
    outputs = []
    for name, paths in (("a", left), ("b", right)):
        with _bridge(tmp_path / name, paths) as bridge:
            bridge.process_cycle(evaluated_at_utc=T3)
            outputs.append(tuple(row.to_dict() for row in bridge.state.ordered_triggers()))
    activity = tuple(tuple(
        row for row in output if row["trigger_kind"] == "ACTIVITY"
    ) for output in outputs)
    assert activity[0] == activity[1]


def test_market_threshold_suppresses_small_churn_but_captures_history(tmp_path):
    paths = _create_sources(tmp_path / "sources")
    with _bridge(tmp_path / "bridge", paths) as bridge:
        first = bridge.process_cycle(evaluated_at_utc=T3)
        snapshot_triggers = first["triggers_by_type"]
        assert snapshot_triggers["MARKET_SNAPSHOT"] == 1
        assert snapshot_triggers["LIQUIDITY_SNAPSHOT"] == 1
    fused = open_fused_v1(paths["fused"])
    try:
        with fused:
            append_fused_snapshot(
                fused, _snapshot("2026-10-16T02:00:00Z", price=2.001, liquidity=100_001),
            )
    finally:
        fused.close()
    with _bridge(tmp_path / "bridge", paths) as bridge:
        final = bridge.process_cycle(evaluated_at_utc="2026-10-16T03:00:00Z")
        assert final["triggers_by_type"]["MARKET_SNAPSHOT"] == 1
        assert final["triggers_by_type"]["LIQUIDITY_SNAPSHOT"] == 1
        connection = bridge.history._connection
        assert connection.execute(
            "SELECT COUNT(*) FROM signal_source_history_v1 WHERE component='market'"
        ).fetchone()[0] == 2


def test_incomplete_risk_is_explicit_and_never_exported_as_fake_context(tmp_path):
    paths = _create_sources(tmp_path / "sources")
    with _bridge(tmp_path / "bridge", paths) as bridge:
        bridge.process_cycle(evaluated_at_utc=T3)
        payload = json.loads(bridge.paths.risk_context_json.read_text())
        assert payload["records"] == []
        assert payload["incomplete_records"]
        assert all(
            "portfolio_value" in row["missing_fields"]
            for row in payload["incomplete_records"]
        )
        assert all(row["known_fields"]["system"]["execution_enabled"] is False
                   for row in payload["incomplete_records"])
        report = json.loads(bridge.paths.report.read_text())
        assert report["missing_risk_field_frequency"]["portfolio_value"] == 7
        assert report["missing_risk_field_frequency"]["quote_observed_at"] == 7


def test_bridge_outputs_feed_runtime_and_shadow_ledger_offline(tmp_path):
    paths = _create_sources(tmp_path / "sources")
    bridge_root = tmp_path / "bridge"
    with _bridge(bridge_root, paths, risk_seed=_risk_seed()) as bridge:
        bridge.process_cycle(evaluated_at_utc=T3)
        trigger_count = len(bridge.state.ordered_triggers())
    with SignalSourceHistoryReaderV1(bridge_root / "source-history.sqlite3") as history:
        config = ShadowDecisionRuntimeConfigV1(
            SignalMaterializationRepositoriesV1(history=history),
            _JsonRiskContextProviderV1(bridge_root / "risk-contexts.json"),
        )
        with ShadowDecisionRuntimeV1(
            root=tmp_path / "runtime", config=config, allow_test_root=True,
            trigger_source=_JsonlTriggerSourceV1(bridge_root / "triggers.jsonl"),
            code_head=HEAD, now=lambda: T3,
        ) as runtime:
            runtime.process_cycle(now_utc=T3)
            assert runtime.ledger.entries_total == trigger_count
            assert runtime.ledger.verify().status.value == "VALID"


def test_atomic_trigger_publication_retries_windows_sharing_violation(
    tmp_path, monkeypatch,
):
    path = tmp_path / "triggers.jsonl"
    path.write_text('{"generation":0}\n', encoding="utf-8")
    real_replace = __import__("os").replace
    attempts = {"count": 0}

    def sharing_then_success(source, destination):
        attempts["count"] += 1
        if attempts["count"] < 3:
            error = PermissionError(13, "Access denied")
            error.winerror = 5
            raise error
        real_replace(source, destination)

    monkeypatch.setattr(
        "m3m3.campaign.durable_decision_intake_bridge_v1.os.replace",
        sharing_then_success,
    )
    sleeps = []
    retries = _atomic_jsonl(
        path, ({"generation": 1},), replace_attempts=3,
        replace_delay_seconds=0.001, sleep=sleeps.append,
    )
    assert retries == 2
    assert sleeps == [0.001, 0.001]
    assert json.loads(path.read_text(encoding="utf-8")) == {"generation": 1}


@pytest.mark.skipif(__import__("os").name != "nt", reason="Windows sharing semantics")
def test_open_reader_cannot_break_bounded_atomic_publication(tmp_path):
    path = tmp_path / "triggers.jsonl"
    path.write_text('{"generation":0}\n', encoding="utf-8")
    reader = path.open("r", encoding="utf-8")
    outcome = {}

    def publish():
        try:
            outcome["retries"] = _atomic_jsonl(
                path, ({"generation": 1},), replace_attempts=100,
                replace_delay_seconds=0.005,
            )
        except BaseException as exc:  # pragma: no cover - asserted below
            outcome["error"] = exc

    worker = threading.Thread(target=publish)
    worker.start()
    time.sleep(0.05)
    assert json.loads(reader.read()) == {"generation": 0}
    reader.close()
    worker.join(timeout=5)
    assert not worker.is_alive()
    assert "error" not in outcome
    assert json.loads(path.read_text(encoding="utf-8")) == {"generation": 1}


def test_trigger_publication_retry_is_visible_in_telemetry_and_warnings(
    tmp_path, monkeypatch,
):
    paths = _create_sources(tmp_path / "sources")
    with _bridge(tmp_path / "bridge", paths) as bridge:
        real_replace = __import__("os").replace
        failed = {"once": False}

        def one_sharing_violation(source, destination):
            if Path(destination) == bridge.paths.trigger_jsonl and not failed["once"]:
                failed["once"] = True
                error = PermissionError(13, "Access denied")
                error.winerror = 5
                raise error
            real_replace(source, destination)

        monkeypatch.setattr(
            "m3m3.campaign.durable_decision_intake_bridge_v1.os.replace",
            one_sharing_violation,
        )
        snapshot = bridge.process_cycle(evaluated_at_utc=T3)
        assert snapshot["trigger_publication_retries"] == 1
        assert any(
            row["code"] == "TRIGGER_PUBLICATION_RETRY"
            for row in bridge.state.warnings()
        )


def test_runtime_recovers_durable_5340_when_json_export_stops_at_5300(tmp_path):
    root = tmp_path / "bridge"
    root.mkdir()
    db = sqlite3.connect(root / "bridge-state.sqlite3")
    try:
        db.execute(
            """CREATE TABLE decision_intake_trigger_v1(
                   trigger_id TEXT PRIMARY KEY,evaluated_at_utc TEXT NOT NULL,
                   durable_order INTEGER NOT NULL,trigger_json TEXT NOT NULL)"""
        )
        triggers = tuple(
            ShadowDecisionTriggerV1.create(
                chain="solana", network="mainnet", token_address=TOKEN,
                trigger_kind=ShadowDecisionTriggerKindV1.SOURCE_UPDATE,
                trigger_identity=f"recovery-{index}", evaluated_at_utc=T3,
                durable_order=index,
                source_digest=canonical_digest({"recovery": index}),
            )
            for index in range(5340)
        )
        db.executemany(
            "INSERT INTO decision_intake_trigger_v1 VALUES(?,?,?,?)",
            tuple((
                trigger.trigger_id, trigger.evaluated_at_utc,
                trigger.durable_order,
                json.dumps(trigger.to_dict(), sort_keys=True),
            ) for trigger in triggers),
        )
        db.commit()
    finally:
        db.close()
    _atomic_jsonl(
        root / "triggers.jsonl",
        (trigger.to_dict() for trigger in triggers[:5300]),
    )
    recovered = _JsonlTriggerSourceV1(root / "triggers.jsonl")()
    assert len(recovered) == 5340
    assert tuple(item.trigger_id for item in recovered) == tuple(
        item.trigger_id for item in triggers
    )
    assert len({item.trigger_id for item in recovered}) == 5340


def test_joint_sqlite_snapshot_does_not_mix_commit_between_frontier_and_triggers(
    tmp_path, monkeypatch,
):
    root = tmp_path / "bridge"
    root.mkdir()
    durable = root / "bridge-state.sqlite3"
    first = ShadowDecisionTriggerV1.create(
        chain="solana", network="mainnet", token_address=TOKEN,
        trigger_kind=ShadowDecisionTriggerKindV1.SOURCE_UPDATE,
        trigger_identity="joint-before", evaluated_at_utc=T3, durable_order=1,
        source_digest=canonical_digest({"joint": 1}),
    )
    second = ShadowDecisionTriggerV1.create(
        chain="solana", network="mainnet", token_address=TOKEN,
        trigger_kind=ShadowDecisionTriggerKindV1.SOURCE_UPDATE,
        trigger_identity="joint-after", evaluated_at_utc=T3, durable_order=2,
        source_digest=canonical_digest({"joint": 2}),
    )
    original_connect = sqlite3.connect
    setup = original_connect(durable, isolation_level=None)
    setup.executescript(
        """PRAGMA journal_mode=WAL;
           CREATE TABLE decision_intake_trigger_v1(
               trigger_id TEXT PRIMARY KEY,evaluated_at_utc TEXT NOT NULL,
               durable_order INTEGER NOT NULL,trigger_json TEXT NOT NULL);
           CREATE TABLE decision_intake_publication_frontier_v1(
               singleton INTEGER PRIMARY KEY,generation INTEGER NOT NULL,
               durable_trigger_count INTEGER NOT NULL,max_evaluated_at_utc TEXT,
               max_durable_order INTEGER,max_trigger_kind TEXT,max_trigger_id TEXT,
               identity_digest TEXT NOT NULL,closed_through_utc TEXT NOT NULL,
               producer_closed_at_utc TEXT NOT NULL);
           CREATE TABLE decision_intake_publication_closed_trigger_v1(
               trigger_id TEXT PRIMARY KEY,generation INTEGER NOT NULL);"""
    )
    first_ids = (first.trigger_id,)
    setup.execute(
        "INSERT INTO decision_intake_trigger_v1 VALUES(?,?,?,?)",
        (first.trigger_id, first.evaluated_at_utc, first.durable_order,
         json.dumps(first.to_dict(), sort_keys=True)),
    )
    setup.execute(
        "INSERT INTO decision_intake_publication_closed_trigger_v1 VALUES(?,1)",
        (first.trigger_id,),
    )
    setup.execute(
        "INSERT INTO decision_intake_publication_frontier_v1 VALUES(1,1,1,?,?,?,?,?,?,?)",
        (first.evaluated_at_utc, first.durable_order, first.trigger_kind.value,
         first.trigger_id, canonical_digest({"identities": first_ids}), T3, T3),
    )
    setup.close()

    writer = original_connect(durable, isolation_level=None)
    writer.execute("PRAGMA journal_mode=WAL")
    writer.execute("BEGIN IMMEDIATE")
    writer.execute(
        "INSERT INTO decision_intake_trigger_v1 VALUES(?,?,?,?)",
        (second.trigger_id, second.evaluated_at_utc, second.durable_order,
         json.dumps(second.to_dict(), sort_keys=True)),
    )
    writer.execute(
        "INSERT INTO decision_intake_publication_closed_trigger_v1 VALUES(?,2)",
        (second.trigger_id,),
    )
    both_ids = tuple(sorted((first.trigger_id, second.trigger_id)))
    writer.execute(
        """UPDATE decision_intake_publication_frontier_v1
           SET generation=2,durable_trigger_count=2,max_durable_order=2,
               max_trigger_id=?,identity_digest=? WHERE singleton=1""",
        (second.trigger_id, canonical_digest({"identities": both_ids})),
    )
    committed = [False]

    class _FrontierCursor:
        def __init__(self, cursor):
            self.cursor = cursor

        def fetchone(self):
            row = self.cursor.fetchone()
            if not committed[0]:
                writer.execute("COMMIT")
                committed[0] = True
            return row

    class _ConnectionProxy:
        def __init__(self, connection):
            object.__setattr__(self, "connection", connection)

        def __getattr__(self, name):
            return getattr(self.connection, name)

        def __setattr__(self, name, value):
            setattr(self.connection, name, value)

        def execute(self, sql, parameters=()):
            cursor = self.connection.execute(sql, parameters)
            if "FROM decision_intake_publication_frontier_v1" in sql:
                return _FrontierCursor(cursor)
            return cursor

    def _connect(*args, **kwargs):
        return _ConnectionProxy(original_connect(*args, **kwargs))

    monkeypatch.setattr(runtime_module.sqlite3, "connect", _connect)
    source = _JsonlTriggerSourceV1(root / "triggers.jsonl")
    before = source.read_consistent_snapshot()
    after = source.read_consistent_snapshot()
    writer.close()

    assert committed[0]
    assert before.frontier["generation"] == 1
    assert before.frontier["trigger_ids"] == first_ids
    assert tuple(trigger.trigger_id for trigger in before.triggers) == first_ids
    assert after.frontier["generation"] == 2
    assert set(after.frontier["trigger_ids"]) == set(both_ids)
    assert {trigger.trigger_id for trigger in after.triggers} == set(both_ids)


def test_tripwires_and_root_confinement_fail_closed(tmp_path):
    assert_intake_bridge_import_surface_safe_v1()

    class Dangerous:
        @property
        def private_key(self):  # pragma: no cover
            raise AssertionError("sensitive property evaluated")

    with pytest.raises(ShadowDecisionRuntimeSafetyErrorV1):
        assert_no_forbidden_decision_intake_capability_v1(Dangerous())
    with pytest.raises(ValueError):
        validate_decision_intake_root_v1(tmp_path / "outside")
    with pytest.raises(ValueError):
        validate_decision_intake_root_v1(
            Path("C:/sample-project/data/shadow/decision_inputs/v6_8_1a")
        )


def test_policy_freeze_rejects_restart_with_changed_semantics(tmp_path):
    paths = _create_sources(tmp_path / "sources")
    root = tmp_path / "bridge"
    with _bridge(root, paths):
        pass
    changed = DurableDecisionIntakePolicyV1(market_material_change_bps=250)
    with pytest.raises(Exception, match="contradict"):
        _bridge(root, paths, policy=changed)


def test_missing_and_incompatible_source_databases_fail_closed(tmp_path):
    missing = DurableDecisionIntakeSourcePathsV1(
        canonical_events=tmp_path / "missing.sqlite3",
    )
    with pytest.raises(ValueError, match="SOURCE_DB_UNAVAILABLE"):
        DurableDecisionIntakeBridgeV1(
            root=tmp_path / "missing-output", sources=missing,
            chain="solana", network="mainnet", allow_test_root=True,
        )
    invalid_path = tmp_path / "invalid.sqlite3"
    connection = sqlite3.connect(invalid_path)
    try:
        connection.execute("CREATE TABLE wallet_event_v1_events(event_id TEXT)")
        connection.commit()
    finally:
        connection.close()
    invalid = DurableDecisionIntakeSourcePathsV1(canonical_events=invalid_path)
    with pytest.raises(ValueError, match="SOURCE_SCHEMA_MISMATCH"):
        DurableDecisionIntakeBridgeV1(
            root=tmp_path / "invalid-output", sources=invalid,
            chain="solana", network="mainnet", allow_test_root=True,
        )


def test_fused_snapshot_captures_real_holder_and_activity_bindings(tmp_path):
    paths = _create_sources(tmp_path / "sources", event_count=0)
    root = tmp_path / "bridge"
    before = paths["fused"].read_bytes()
    with _bridge(root, paths) as bridge:
        bridge.process_cycle(evaluated_at_utc=T3)
    with sqlite3.connect(root / "source-history.sqlite3") as connection:
        components = dict(connection.execute(
            "SELECT component,COUNT(*) FROM signal_source_history_v1 GROUP BY component"
        ))
        activity_payload = json.loads(connection.execute(
            "SELECT payload_json FROM signal_source_history_v1 "
            "WHERE component='activity' ORDER BY persisted_at_utc DESC LIMIT 1"
        ).fetchone()[0])
        holder_payload = json.loads(connection.execute(
            "SELECT payload_json FROM signal_source_history_v1 "
            "WHERE component='holder' ORDER BY persisted_at_utc DESC LIMIT 1"
        ).fetchone()[0])
    assert components["activity"] > 0
    assert components["holder"] > 0
    assert activity_payload["payload_type"] == "ActivityMetricsV1"
    assert activity_payload["data"]["swap_count_24h"] == 40
    assert holder_payload["data"]["holder_count"] == 100
    assert paths["fused"].read_bytes() == before


def _legacy_available_at(bridge, candidate, boundary):
    """Pre-change reference: consults the full publication_frontier()."""
    frontier = bridge.state.publication_frontier()
    if (
        frontier is not None
        and _parse_utc(candidate.event_at_utc)
        <= _parse_utc(frontier["closed_through_utc"])
    ):
        return boundary
    watermark = bridge.state.watermark(candidate.source.value)
    if (watermark["bootstrap_complete"]
            and (watermark["last_event_at_utc"] is None
                 or candidate.event_at_utc <= watermark["last_event_at_utc"])):
        return boundary
    return candidate.event_at_utc


def test_available_at_uses_frontier_meta_and_matches_the_full_frontier_logic(tmp_path):
    from types import SimpleNamespace
    from m3m3.decision.intake_bridge_contract_v1 import DecisionIntakeSourceV1

    paths = _create_sources(tmp_path / "sources", event_count=0)
    source = next(iter(DecisionIntakeSourceV1))
    boundary = "2026-10-16T05:00:00.000000Z"
    probes = ("2026-10-15T00:00:00.000000Z", T0.replace("Z", ".000000Z"),
              T3.replace("Z", ".000000Z"), "2026-10-16T01:00:00.000000Z", "2027-01-01T00:00:00.000000Z")
    with _bridge(tmp_path / "bridge", paths) as bridge:
        calls = []
        real = bridge.state.publication_frontier
        bridge.state.publication_frontier = lambda: (calls.append(1), real())[1]

        def check():
            for event_at in probes:
                candidate = SimpleNamespace(event_at_utc=event_at, source=source)
                assert bridge._available_at(candidate, boundary) == _legacy_available_at(
                    bridge, candidate, boundary)
            assert bridge.state.publication_frontier_meta() == (
                None if (frontier := real()) is None
                else {k: v for k, v in frontier.items() if k != "trigger_ids"})

        calls.clear()
        assert bridge.state.publication_frontier_meta() is None
        # absent frontier, no watermark
        check()
        # absent frontier, bootstrap complete with and without last_event_at_utc
        bridge.state.mark_bootstrap_complete(source.value)
        check()
        bridge.state._connection.execute(
            "UPDATE decision_intake_watermark_v1 SET last_event_at_utc=? WHERE source_name=?",
            (T3.replace("Z", ".000000Z"), source.value))
        check()
        # closed frontier: rows before / after closed_through_utc
        bridge.process_cycle(evaluated_at_utc=T3)
        assert bridge.state.publication_frontier_meta()["closed_through_utc"] == T3.replace("Z", ".000000Z")
        check()
        bridge.state._connection.execute(
            "UPDATE decision_intake_watermark_v1 SET last_event_at_utc=NULL")
        check()
        calls.clear()
        for event_at in probes:
            bridge._available_at(SimpleNamespace(event_at_utc=event_at, source=source), boundary)
        assert calls == []  # _available_at never loads the closed trigger ids
