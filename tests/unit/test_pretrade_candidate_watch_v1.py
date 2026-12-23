"""Pre-Trade Candidate Watch V1 acceptance tests."""
import ast
from dataclasses import replace
from decimal import Decimal
import json
from pathlib import Path
import sqlite3

from m3m3.events.canonical_trade_v1 import (
    CanonicalAssetAmountV1, CanonicalAssetReferenceV1, CanonicalWalletTradeV1,
)
from m3m3.events.targeted_market_watch_v1 import TargetedMarketWatchPolicyV1
from m3m3.events.pretrade_candidate_v1 import PreTradeCandidateV1
from m3m3.events.wallet_trade_outcome_v1 import CanonicalMarketPriceObservationV1
from m3m3.market_watch.pretrade_candidate_v1 import (
    DEFAULT_CANDIDATE_LIMIT, DEFAULT_LOOKBACK_SECONDS,
    DEFAULT_PREWATCH_DURATION_SECONDS,
    PreTradeCandidateCoordinatorV1, main, manual_candidate,
    select_recent_shadow_candidates,
)
from m3m3.market_watch.targeted_v1 import (
    register_trade_market_watch, run_targeted_market_watch_cycle,
)
from m3m3.fusion.materializer_v1 import materialize_cycle
from m3m3.ingestion.gmgn.targeted_market_watch_v1 import GMGNTokenInfoTargetedCollectorV1
from m3m3.normalization.fused_market_price_v1 import load_fused_market_prices
from m3m3.storage.shadow_v1 import open_shadow_v1
from m3m3.storage.targeted_market_watch_v1 import TargetedMarketWatchStoreV1
from m3m3.wallet_intelligence.trade_outcome_v1 import evaluate_trade_market_outcome

ROOT = Path(__file__).resolve().parents[2]
TOKEN = "9efYkCp6XK1wMTBpbeQZeMvTAoZ3fYzfaqRxyN5ipump"
OTHER = "OtherToken111111111111111111111111111111111"
CHAIN = "solana:mainnet"
T0 = "2026-09-19T12:00:00Z"


def candidate(token=TOKEN, source="manual:test", now=T0):
    return manual_candidate(
        chain=CHAIN, asset_identifier=token, source_id=source, now_utc=now)


def shadow_connection(path=":memory:"):
    connection = sqlite3.connect(path)
    connection.execute("""
        CREATE TABLE shadow_v1_observations(
          observation_id TEXT PRIMARY KEY,chain TEXT,address TEXT,
          captured_at_utc TEXT,source_identifier TEXT,quality_state TEXT)
    """)
    return connection


def shadow_row(connection, number, *, token=TOKEN, chain="sol", second=0,
               quality="ACCEPT", source="GMGN:market/trenches"):
    observation_id = f"{number:064x}"
    connection.execute(
        "INSERT INTO shadow_v1_observations VALUES(?,?,?,?,?,?)",
        (observation_id, chain, token,
         f"2026-09-19T11:59:{second:02d}.000000Z", source, quality))
    connection.commit()
    return observation_id


def trade(number, wallet):
    marker = f"{number:064x}"
    return CanonicalWalletTradeV1(
        CHAIN, f"tx-{number}", wallet, T0, "BUY",
        CanonicalAssetAmountV1.from_raw(
            CanonicalAssetReferenceV1.token(TOKEN), 100, 6),
        CanonicalAssetAmountV1.from_raw(
            CanonicalAssetReferenceV1.token("USDC"), 10, 6),
        marker, marker, "fixture", marker)


def test_manual_candidate_registers_one_watch_without_network(tmp_path, capsys):
    path = tmp_path / "watch.sqlite3"
    assert main(["register", "--chain", CHAIN, "--asset", TOKEN,
                 "--watch-db", str(path), "--source-id", "manual:test",
                 "--now", T0]) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["prewatch_registered"] == result["prewatch_active"] == 1
    with TargetedMarketWatchStoreV1(path) as store:
        assert len(store.list_watches()) == 1
        assert store.list_triggers()[0]["trigger_type"] == "MANUAL"
        assert store.list_attempts() == ()


def test_discovery_selector_is_read_only_recent_chain_quality_ordered_and_limited(tmp_path):
    path = tmp_path / "shadow.sqlite3"; connection = shadow_connection(path)
    try:
        newest = shadow_row(connection, 1, token=TOKEN, second=50)
        shadow_row(connection, 2, token=TOKEN, second=40)
        second = shadow_row(connection, 3, token=OTHER, second=50,
                            quality="DEGRADED")
        shadow_row(connection, 4, token="rejected", second=55, quality="REJECT")
        shadow_row(connection, 5, token="wrong-chain", chain="robinhood", second=59)
        shadow_row(connection, 6, token="targeted", second=58,
                   source="GMGN:token/info")
        shadow_row(connection, 7, token="future", second=59)
        connection.execute(
            "UPDATE shadow_v1_observations SET captured_at_utc='2026-09-19T12:00:01Z' "
            "WHERE address='future'")
        connection.commit()
        before = path.read_bytes()
        rows = select_recent_shadow_candidates(
            connection, chain=CHAIN, now_utc=T0, lookback_seconds=60, limit=2)
        assert [row.source_id for row in rows] == sorted((newest, second), reverse=True)
        assert {row.asset.identifier for row in rows} == {TOKEN, OTHER}
        assert path.read_bytes() == before
    finally:
        connection.close()


def test_discovery_recency_limit_and_zero_recent_are_safe():
    connection = shadow_connection()
    try:
        shadow_row(connection, 1, second=1)
        assert select_recent_shadow_candidates(
            connection, chain=CHAIN, now_utc="2026-09-19T12:10:00Z",
            lookback_seconds=300, limit=5) == ()
        assert select_recent_shadow_candidates(
            connection, chain=CHAIN, now_utc=T0,
            lookback_seconds=300, limit=0) == ()
    finally:
        connection.close()


def test_repeated_shadow_discovery_is_unchanged_without_trigger_or_ttl_churn(tmp_path):
    policy = TargetedMarketWatchPolicyV1(duration_seconds=300)
    with TargetedMarketWatchStoreV1(tmp_path / "watch.sqlite3") as store:
        coordinator = PreTradeCandidateCoordinatorV1(store, policy=policy)
        connection = shadow_connection()
        try:
            shadow_row(connection, 11, second=30)
            discovery = select_recent_shadow_candidates(
                connection, chain=CHAIN, now_utc=T0,
                lookback_seconds=300, limit=1)[0]
            first = coordinator.sync((discovery,), now_utc=T0)
            watch = store.get(first.registrations[0].watch_id)
            repeated = coordinator.sync(
                (discovery,), now_utc="2026-09-19T12:04:00Z")
            after = store.get(watch.watch_id)

            assert first.registered == 1
            assert repeated.unchanged == 1
            assert repeated.renewed == 0
            assert repeated.registrations[0].status == "UNCHANGED"
            assert len(store.list_triggers(watch.watch_id)) == 1
            assert after.expires_at_utc == watch.expires_at_utc
            assert after.next_due_at_utc == watch.next_due_at_utc
        finally:
            connection.close()


def test_capacity_reached_preserves_existing_watch_without_eviction(tmp_path):
    policy = TargetedMarketWatchPolicyV1(max_active_watches=1)
    with TargetedMarketWatchStoreV1(tmp_path / "watch.sqlite3") as store:
        coordinator = PreTradeCandidateCoordinatorV1(store, policy=policy)
        first = coordinator.sync((candidate(),), now_utc=T0)
        existing = store.list_watches()
        rejected = coordinator.sync((candidate(OTHER),), now_utc=T0)
        assert first.registered == 1
        assert rejected.capacity_rejected == 1
        assert store.list_watches() == existing
        assert store.list_attempts() == ()


def test_expired_watch_reactivates_same_identity_and_keeps_triggers(tmp_path):
    policy = TargetedMarketWatchPolicyV1(duration_seconds=60)
    with TargetedMarketWatchStoreV1(tmp_path / "watch.sqlite3") as store:
        coordinator = PreTradeCandidateCoordinatorV1(store, policy=policy)
        first = coordinator.register(candidate(source="manual:first"), now_utc=T0)
        run_targeted_market_watch_cycle(
            store, provider=None, now_utc="2026-09-19T12:01:00Z", policy=policy)
        renewed = coordinator.register(
            candidate(source="manual:again", now="2026-09-19T12:02:00Z"),
            now_utc="2026-09-19T12:02:00Z")
        assert renewed.status == "RENEWED"
        assert renewed.watch_id == first.watch_id
        assert store.get(first.watch_id).state == "ACTIVE"
        assert len(store.list_triggers(first.watch_id)) == 2


def test_discovery_manual_and_two_trades_share_watch_and_trigger_history(tmp_path):
    with TargetedMarketWatchStoreV1(tmp_path / "watch.sqlite3") as store:
        coordinator = PreTradeCandidateCoordinatorV1(store)
        connection = shadow_connection()
        observation_id = shadow_row(connection, 8, second=30)
        discovery = select_recent_shadow_candidates(
            connection, chain=CHAIN, now_utc=T0, lookback_seconds=300, limit=5)[0]
        coordinator.register(discovery, now_utc=T0)
        coordinator.register(candidate(), now_utc=T0)
        register_trade_market_watch(trade(1, "wallet-a"), store, now_utc=T0)
        register_trade_market_watch(trade(2, "wallet-b"), store, now_utc=T0)
        assert len(store.list_watches()) == 1
        assert store.list_watches()[0].trigger_type == "CANONICAL_TRADE"
        assert coordinator.active_count() == 0
        triggers = store.list_triggers()
        assert sorted(row["trigger_type"] for row in triggers) == [
            "CANONICAL_TRADE", "CANONICAL_TRADE", "DISCOVERY", "MANUAL"]
        discovery_trigger = next(row for row in triggers
                                 if row["trigger_type"] == "DISCOVERY")
        assert discovery_trigger["trigger_id"] == observation_id
        connection.close()


def observation(number, timestamp, value="1"):
    return CanonicalMarketPriceObservationV1(
        CHAIN, CanonicalAssetReferenceV1.token(TOKEN), timestamp,
        Decimal(value), "USD_REFERENCE", "fixture:prewatch", f"{number:064x}",
        "ACCEPT")


def test_pretrade_anchor_makes_300_600_1800_evaluable_without_lookahead(tmp_path):
    with TargetedMarketWatchStoreV1(tmp_path / "watch.sqlite3") as store:
        PreTradeCandidateCoordinatorV1(store).register(
            candidate(now="2026-09-19T11:58:30Z"),
            now_utc="2026-09-19T11:58:30Z")
        prices = (
            observation(1, "2026-09-19T11:58:30Z"),
            observation(2, "2026-09-19T11:59:30Z"),
            observation(3, "2026-09-19T12:01:00Z", "1.1"),
            observation(4, "2026-09-19T12:05:00Z", "1.2"),
            observation(5, "2026-09-19T12:10:00Z", "1.5"),
            observation(6, "2026-09-19T12:30:00Z", "2"),
        )
        canonical = trade(3, "wallet-a")
        for horizon in (300, 600, 1800):
            outcome = evaluate_trade_market_outcome(canonical, prices, horizon)
            assert outcome.coverage_status == "COMPLETE"
            assert outcome.anchor_timestamp_utc == "2026-09-19T11:59:30.000000Z"
            assert outcome.horizon_timestamp_utc == {
                300: "2026-09-19T12:05:00.000000Z",
                600: "2026-09-19T12:10:00.000000Z",
                1800: "2026-09-19T12:30:00.000000Z",
            }[horizon]


def test_future_only_observation_is_not_anchor():
    outcome = evaluate_trade_market_outcome(
        trade(4, "wallet-a"),
        (observation(9, "2026-09-19T12:00:05Z"),), 300)
    assert outcome.coverage_status == "INSUFFICIENT"
    assert outcome.anchor_observation_id is None
    assert outcome.reason_codes == ("NO_ANCHOR_PRICE",)


def test_provider_is_optional_and_core_has_no_network_or_provider_imports(tmp_path):
    with TargetedMarketWatchStoreV1(tmp_path / "watch.sqlite3") as store:
        PreTradeCandidateCoordinatorV1(store).register(candidate(), now_utc=T0)
        cycle = run_targeted_market_watch_cycle(store, provider=None, now_utc=T0)
        assert cycle["selected"] == 1 and cycle["attempted"] == 0
    path = ROOT / "src/m3m3/market_watch/pretrade_candidate_v1.py"
    imports = [node for node in ast.walk(ast.parse(path.read_text()))
               if isinstance(node, (ast.Import, ast.ImportFrom))]
    imported = "\n".join(ast.unparse(node).lower() for node in imports)
    assert all(name not in imported for name in (
        "gmgn", "requests", "urllib", "httpx", "rpc"))
    text = path.read_text().lower()
    assert all(name not in text for name in (
        "candidate_score", "token ranking", "buy recommendation",
        "private_key", "wallet signing", "machine learning"))
    assert (DEFAULT_CANDIDATE_LIMIT, DEFAULT_LOOKBACK_SECONDS,
            DEFAULT_PREWATCH_DURATION_SECONDS) == (5, 300, 300)


def test_future_source_contract_is_descriptive_but_not_implemented(tmp_path):
    reserved = PreTradeCandidateV1(
        CHAIN, CanonicalAssetReferenceV1.token(TOKEN), "SMART_MONEY",
        "future:evidence", T0)
    assert reserved.to_dict()["trigger_type"] is None
    with TargetedMarketWatchStoreV1(tmp_path / "watch.sqlite3") as store:
        try:
            PreTradeCandidateCoordinatorV1(store).register(reserved, now_utc=T0)
        except ValueError as exc:
            assert "reserved but not implemented" in str(exc)
        else:
            raise AssertionError("reserved source must not register a watch")
        assert store.list_watches() == ()


class FakeClient:
    def __init__(self, payload):
        self.payload = payload; self.calls = []

    def run(self, args):
        self.calls.append(args)
        return type("Response", (), {
            "payload": self.payload, "returncode": 0, "stderr": ""})()


def test_offline_candidate_watch_shadow_fusion_and_all_horizons(tmp_path):
    token = "So11111111111111111111111111111111111111112"
    times = iter((
        "2026-09-19T11:58:30Z", "2026-09-19T11:59:30Z",
        "2026-09-19T12:01:00Z", "2026-09-19T12:05:00Z",
        "2026-09-19T12:10:00Z", "2026-09-19T12:30:00Z",
    ))
    payload = json.loads((ROOT / "tests/fixtures/gmgn_v1_sol_token_info.json").read_text())
    shadow = open_shadow_v1(tmp_path / "shadow.sqlite3")
    try:
        client = FakeClient(payload)
        provider = GMGNTokenInfoTargetedCollectorV1(
            shadow, client=client, now=lambda: next(times))
        with TargetedMarketWatchStoreV1(tmp_path / "watch.sqlite3") as store:
            coordinator = PreTradeCandidateCoordinatorV1(store)
            coordinator.register(manual_candidate(
                chain=CHAIN, asset_identifier=token, source_id="manual:offline",
                now_utc="2026-09-19T11:58:30Z"),
                now_utc="2026-09-19T11:58:30Z")
            base = trade(99, "wallet-a")
            canonical = replace(base, target=CanonicalAssetAmountV1.from_raw(
                CanonicalAssetReferenceV1.token(token), 100, 6))
            for timestamp in (
                    "2026-09-19T11:58:30Z", "2026-09-19T11:59:30Z"):
                result = run_targeted_market_watch_cycle(
                    store, provider=provider, now_utc=timestamp)
                assert result["success"] == 1
            register_trade_market_watch(
                canonical, store, now_utc=T0,
                policy=TargetedMarketWatchPolicyV1(duration_seconds=2100))
            for timestamp in (
                    "2026-09-19T12:01:00Z", "2026-09-19T12:05:00Z",
                    "2026-09-19T12:10:00Z", "2026-09-19T12:30:00Z"):
                result = run_targeted_market_watch_cycle(
                    store, provider=provider, now_utc=timestamp)
                assert result["success"] == 1
            assert len(store.list_watches()) == 1
            assert store.list_watches()[0].trigger_type == "CANONICAL_TRADE"
            assert len(store.list_attempts()) == 6
        fusion = materialize_cycle(shadow)
        prices = load_fused_market_prices(
            shadow, chain=CHAIN, asset_identifier=token)
        assert fusion.persisted == len(prices) == 6
        for horizon in (300, 600, 1800):
            outcome = evaluate_trade_market_outcome(canonical, prices, horizon)
            assert outcome.coverage_status == "COMPLETE"
            assert outcome.anchor_timestamp_utc == "2026-09-19T11:59:30.000000Z"
        assert len(client.calls) == 6
    finally:
        shadow.close()
