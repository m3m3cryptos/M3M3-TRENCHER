from __future__ import annotations

import ast
import json
from pathlib import Path

import pytest

from m3m3.decision.evidence_provenance_contract_v1 import EVIDENCE_PROVENANCE_VERSION_V1
from m3m3.events.canonical_trade_v1 import (
    CanonicalAssetAmountV1, CanonicalAssetReferenceV1, CanonicalWalletTradeV1,
)
from m3m3.events.targeted_market_watch_v1 import (
    TargetedMarketWatchAttemptV1, TargetedMarketWatchPolicyV1,
)
from m3m3.fusion.materializer_v1 import materialize_cycle
from m3m3.ingestion.gmgn.targeted_market_watch_v1 import GMGNTokenInfoTargetedCollectorV1
from m3m3.market_watch.cli_v1 import main as watcher_cli
from m3m3.market_watch.errors import (
    MarketWatchCapacityError, MarketWatchRateLimitedError,
)
from m3m3.market_watch.targeted_v1 import (
    apply_market_watch_attempt, cancel_market_watch, create_targeted_market_watch,
    next_scheduled_due, register_market_watch, register_trade_market_watch,
    run_targeted_market_watch_cycle, select_due_market_watches,
    trade_market_watch_is_timely,
)
from m3m3.normalization.fused_market_price_v1 import load_fused_market_prices
from m3m3.storage.shadow_v1 import open_shadow_v1
from m3m3.storage.targeted_market_watch_v1 import TargetedMarketWatchStoreV1
from m3m3.wallet_intelligence.trade_outcome_v1 import evaluate_trade_market_outcome


ROOT = Path(__file__).resolve().parents[2]
FIXTURES = ROOT / "tests" / "fixtures"
TOKEN = "So11111111111111111111111111111111111111112"
T0 = "2026-01-01T12:00:00Z"


def asset(value=TOKEN):
    return CanonicalAssetReferenceV1.token(value)


def trade(*, kind="BUY", token=TOKEN, timestamp=T0):
    target = CanonicalAssetAmountV1.from_raw(asset(token), 12_500, 6)
    quote = CanonicalAssetAmountV1.from_raw(
        CanonicalAssetReferenceV1.token("USDC"), 100_000, 6)
    return CanonicalWalletTradeV1(
        chain="solana:mainnet", tx_hash=f"tx-{kind}-{token}", wallet_address="wallet",
        block_timestamp_utc=timestamp, trade_type=kind, target=target, quote=quote,
        source_evidence_id="1" * 64, source_classification_id="2" * 64,
        source_identifier="test", raw_evidence_hash="3" * 64,
    )


def register(store, *, token=TOKEN, trigger="one", now=T0, policy=None):
    kwargs = {} if policy is None else {"policy": policy}
    return register_market_watch(
        store, chain="solana:mainnet", asset=asset(token), trigger_type="MANUAL",
        trigger_id=trigger, trigger_timestamp_utc=now, now_utc=now, **kwargs)


def test_policy_defaults_and_contract_round_trip_are_exact():
    policy = TargetedMarketWatchPolicyV1()
    assert (policy.cadence_seconds, policy.duration_seconds,
            policy.max_active_watches, policy.max_attempts_per_cycle) == (60, 2100, 10, 5)
    watch = create_targeted_market_watch(
        chain="solana:mainnet", asset=asset(), trigger_type="MANUAL",
        trigger_id="manual-1", trigger_timestamp_utc=T0, now_utc=T0)
    assert watch.state == "ACTIVE"
    assert watch.next_due_at_utc == "2026-01-01T12:00:00.000000Z"
    assert watch.expires_at_utc == "2026-01-01T12:35:00.000000Z"
    assert type(watch.cadence_seconds) is int
    assert all(not isinstance(value, float) for value in watch.to_dict().values())
    assert watch.from_dict(watch.to_dict()) == watch


def test_trade_market_watch_timeliness_is_bounded_by_policy():
    policy = TargetedMarketWatchPolicyV1(duration_seconds=2100)
    recent = trade(timestamp="2026-01-01T11:30:00Z")
    stale = trade(timestamp="2026-01-01T11:24:59Z")
    future = trade(timestamp="2026-01-01T12:00:01Z")
    assert trade_market_watch_is_timely(recent, now_utc=T0, policy=policy)
    assert not trade_market_watch_is_timely(stale, now_utc=T0, policy=policy)
    assert not trade_market_watch_is_timely(future, now_utc=T0, policy=policy)


@pytest.mark.parametrize("kind", ["BUY", "SELL"])
def test_canonical_trade_registers_only_target_asset(kind, tmp_path):
    with TargetedMarketWatchStoreV1(tmp_path / "watch.sqlite") as store:
        watch = register_trade_market_watch(trade(kind=kind), store, now_utc=T0)
        assert watch.asset == asset()
        assert store.get_by_asset(
            chain="solana:mainnet",
            asset=CanonicalAssetReferenceV1.token("USDC")) is None
        assert store.list_triggers()[0]["trigger_type"] == "CANONICAL_TRADE"


def test_same_asset_renews_one_watch_and_keeps_append_only_trigger_history(tmp_path):
    path = tmp_path / "watch.sqlite"
    with TargetedMarketWatchStoreV1(path) as store:
        first = register(store, trigger="one")
        again = register(store, trigger="one", now="2026-01-01T12:00:05Z")
        second = register(store, trigger="two", now="2026-01-01T12:01:00Z")
        assert first.watch_id == again.watch_id == second.watch_id
        assert len(store.list_watches()) == 1
        assert [row["trigger_id"] for row in store.list_triggers()] == ["one", "two"]
        assert second.expires_at_utc == "2026-01-01T12:36:00.000000Z"
    with TargetedMarketWatchStoreV1(path) as restarted:
        assert restarted.get(first.watch_id) == second


def test_canonical_trade_watch_cannot_regress_to_an_older_trigger(tmp_path):
    with TargetedMarketWatchStoreV1(tmp_path / "watch.sqlite") as store:
        newer = register_market_watch(
            store, chain="solana:mainnet", asset=asset(),
            trigger_type="CANONICAL_TRADE", trigger_id="newer-trade",
            trigger_timestamp_utc="2026-01-01T12:02:00Z",
            now_utc="2026-01-01T12:02:00Z")
        replayed_older = register_market_watch(
            store, chain="solana:mainnet", asset=asset(),
            trigger_type="CANONICAL_TRADE", trigger_id="older-trade",
            trigger_timestamp_utc="2026-01-01T12:01:00Z",
            now_utc="2026-01-01T12:03:00Z")

        assert replayed_older == newer
        assert store.get(newer.watch_id).trigger_id == "newer-trade"
        assert store.get(newer.watch_id).trigger_timestamp_utc == \
            "2026-01-01T12:02:00.000000Z"
        assert [row["trigger_id"] for row in store.list_triggers()] == [
            "newer-trade", "older-trade"]

        stable_high = register_market_watch(
            store, chain="solana:mainnet", asset=asset(),
            trigger_type="CANONICAL_TRADE", trigger_id="z-stable-tie",
            trigger_timestamp_utc="2026-01-01T12:02:00Z",
            now_utc="2026-01-01T12:04:00Z")
        stable_low = register_market_watch(
            store, chain="solana:mainnet", asset=asset(),
            trigger_type="CANONICAL_TRADE", trigger_id="a-stable-tie",
            trigger_timestamp_utc="2026-01-01T12:02:00Z",
            now_utc="2026-01-01T12:05:00Z")
        assert stable_low == stable_high
        assert stable_high.trigger_id == "z-stable-tie"


def test_chain_is_part_of_watch_identity(tmp_path):
    with TargetedMarketWatchStoreV1(tmp_path / "watch.sqlite") as store:
        first = register(store)
        second = register_market_watch(
            store, chain="robinhood:mainnet", asset=asset(), trigger_type="DISCOVERY",
            trigger_id="discovery", trigger_timestamp_utc=T0, now_utc=T0)
        assert first.watch_id != second.watch_id
        assert len(store.list_watches()) == 2


def test_capacity_is_enforced_but_renewal_is_allowed(tmp_path):
    policy = TargetedMarketWatchPolicyV1(max_active_watches=1)
    with TargetedMarketWatchStoreV1(tmp_path / "watch.sqlite") as store:
        register(store, policy=policy)
        register(store, trigger="renewed", policy=policy)
        with pytest.raises(MarketWatchCapacityError):
            register(store, token="another", policy=policy)


def test_due_selection_is_deterministic_bounded_and_provider_optional(tmp_path):
    policy = TargetedMarketWatchPolicyV1(max_attempts_per_cycle=1)
    with TargetedMarketWatchStoreV1(tmp_path / "watch.sqlite") as store:
        one = register(store, token="one")
        two = register(store, token="two")
        expected = sorted((one, two), key=lambda item: item.watch_id)[0]
        assert select_due_market_watches(store.list_watches(), T0, 1) == (expected,)
        result = run_targeted_market_watch_cycle(
            store, provider=None, now_utc=T0, policy=policy)
        assert result == {
            "due_total": 2, "due_canonical": 0, "due_pretrade": 2,
            "oldest_due_seconds": 0,
            "selected": 1, "selected_canonical": 0, "selected_pretrade": 1,
            "deferred_total": 1, "deferred_canonical": 0,
            "deferred_pretrade": 1,
            "attempted": 0, "success": 0, "failed": 0,
            "rate_limited": 0, "expired": 0}
        assert store.list_attempts() == ()


def test_due_selection_reserves_both_lanes_then_follows_global_oldest_due(tmp_path):
    policy = TargetedMarketWatchPolicyV1(max_active_watches=30,
                                         max_attempts_per_cycle=10)
    with TargetedMarketWatchStoreV1(tmp_path / "watch.sqlite") as store:
        for index in range(8):
            register_market_watch(
                store, chain="solana:mainnet", asset=asset(f"pretrade-{index}"),
                trigger_type="DISCOVERY", trigger_id=f"discovery-{index}",
                trigger_timestamp_utc="2026-01-01T11:59:00Z",
                now_utc="2026-01-01T11:59:00Z", policy=policy)
        for index in range(8):
            register_market_watch(
                store, chain="solana:mainnet", asset=asset(f"trade-{index}"),
                trigger_type="CANONICAL_TRADE", trigger_id=f"trade-{index}",
                trigger_timestamp_utc=T0, now_utc=T0, policy=policy)

        selected = select_due_market_watches(
            store.list_watches(), T0, policy.max_attempts_per_cycle)

        assert len(selected) == 10
        assert sum(row.trigger_type == "DISCOVERY" for row in selected) == 8
        assert sum(row.trigger_type == "CANONICAL_TRADE" for row in selected) == 2

        selected_ids = {row.watch_id for row in selected}
        oldest_pretrade = sorted(
            (
                row for row in store.list_watches()
                if row.trigger_type == "DISCOVERY"
            ),
            key=lambda row: (row.next_due_at_utc, row.watch_id),
        )[0]
        oldest_canonical = sorted(
            (
                row for row in store.list_watches()
                if row.trigger_type == "CANONICAL_TRADE"
            ),
            key=lambda row: (row.next_due_at_utc, row.watch_id),
        )[0]
        assert oldest_pretrade.watch_id in selected_ids
        assert oldest_canonical.watch_id in selected_ids


def test_due_selection_adapts_when_canonical_lane_is_older(tmp_path):
    policy = TargetedMarketWatchPolicyV1(max_active_watches=30,
                                         max_attempts_per_cycle=10)
    with TargetedMarketWatchStoreV1(tmp_path / "watch.sqlite") as store:
        for index in range(8):
            register_market_watch(
                store, chain="solana:mainnet", asset=asset(f"trade-old-{index}"),
                trigger_type="CANONICAL_TRADE", trigger_id=f"trade-old-{index}",
                trigger_timestamp_utc="2026-01-01T11:59:00Z",
                now_utc="2026-01-01T11:59:00Z", policy=policy)
        for index in range(8):
            register_market_watch(
                store, chain="solana:mainnet", asset=asset(f"pretrade-new-{index}"),
                trigger_type="DISCOVERY", trigger_id=f"pretrade-new-{index}",
                trigger_timestamp_utc=T0, now_utc=T0, policy=policy)

        selected = select_due_market_watches(
            store.list_watches(), T0, policy.max_attempts_per_cycle)

        assert len(selected) == 10
        assert sum(row.trigger_type == "CANONICAL_TRADE" for row in selected) == 8
        assert sum(row.trigger_type == "DISCOVERY" for row in selected) == 2


def test_single_slot_scheduler_does_not_starve_either_lane(tmp_path):
    policy = TargetedMarketWatchPolicyV1(max_active_watches=4,
                                         max_attempts_per_cycle=1)
    with TargetedMarketWatchStoreV1(tmp_path / "watch.sqlite") as store:
        canonical = register_market_watch(
            store, chain="solana:mainnet", asset=asset("trade-single"),
            trigger_type="CANONICAL_TRADE", trigger_id="trade-single",
            trigger_timestamp_utc=T0, now_utc=T0, policy=policy)
        pretrade = register_market_watch(
            store, chain="solana:mainnet", asset=asset("pretrade-single"),
            trigger_type="DISCOVERY", trigger_id="pretrade-single",
            trigger_timestamp_utc=T0, now_utc=T0, policy=policy)

        first = select_due_market_watches(store.list_watches(), T0, 1)
        assert len(first) == 1
        attempt = TargetedMarketWatchAttemptV1(
            first[0].watch_id, first[0].next_due_at_utc, T0, "SUCCESS",
            "single-slot-observation", None)
        store.record_attempt(apply_market_watch_attempt(first[0], attempt), attempt)

        second = select_due_market_watches(store.list_watches(), T0, 1)
        assert len(second) == 1
        assert {first[0].watch_id, second[0].watch_id} == {
            canonical.watch_id, pretrade.watch_id}


def test_stale_pretrade_evidence_cannot_keep_extending_watch_ttl(tmp_path):
    policy = TargetedMarketWatchPolicyV1(duration_seconds=300)
    with TargetedMarketWatchStoreV1(tmp_path / "watch.sqlite") as store:
        first = register_market_watch(
            store, chain="solana:mainnet", asset=asset("pretrade-ttl"),
            trigger_type="DISCOVERY", trigger_id="discovery-1",
            trigger_timestamp_utc=T0, now_utc=T0, policy=policy)
        assert first.expires_at_utc == "2026-01-01T12:05:00.000000Z"

        stale = register_market_watch(
            store, chain="solana:mainnet", asset=asset("pretrade-ttl"),
            trigger_type="DISCOVERY", trigger_id="discovery-1",
            trigger_timestamp_utc=T0, now_utc="2026-01-01T12:04:00Z",
            policy=policy)
        assert stale.expires_at_utc == first.expires_at_utc
        assert stale.trigger_id == "discovery-1"

        fresher = register_market_watch(
            store, chain="solana:mainnet", asset=asset("pretrade-ttl"),
            trigger_type="DISCOVERY", trigger_id="discovery-2",
            trigger_timestamp_utc="2026-01-01T12:04:00Z",
            now_utc="2026-01-01T12:04:00Z", policy=policy)
        assert fresher.expires_at_utc == "2026-01-01T12:09:00.000000Z"
        assert fresher.trigger_id == "discovery-2"


def test_canonical_trade_promotes_discovery_immediately_and_cannot_be_demoted(tmp_path):
    pretrade_policy = TargetedMarketWatchPolicyV1(duration_seconds=300)
    trade_policy = TargetedMarketWatchPolicyV1(duration_seconds=2100)
    with TargetedMarketWatchStoreV1(tmp_path / "watch.sqlite") as store:
        discovery = register_market_watch(
            store, chain="solana:mainnet", asset=asset(),
            trigger_type="DISCOVERY", trigger_id="discovery",
            trigger_timestamp_utc=T0, now_utc=T0, policy=pretrade_policy)
        assert discovery.expires_at_utc == "2026-01-01T12:05:00.000000Z"
        attempt = TargetedMarketWatchAttemptV1(
            discovery.watch_id, discovery.next_due_at_utc, T0, "SUCCESS",
            "pretrade-observation", None)
        store.record_attempt(apply_market_watch_attempt(discovery, attempt), attempt)
        assert store.get(discovery.watch_id).next_due_at_utc == \
            "2026-01-01T12:01:00.000000Z"

        promoted = register_market_watch(
            store, chain="solana:mainnet", asset=asset(),
            trigger_type="CANONICAL_TRADE", trigger_id="trade",
            trigger_timestamp_utc="2026-01-01T12:00:30Z",
            now_utc="2026-01-01T12:00:30Z", policy=trade_policy)
        assert promoted.trigger_type == "CANONICAL_TRADE"
        assert promoted.next_due_at_utc == "2026-01-01T12:00:30.000000Z"
        assert promoted.expires_at_utc == "2026-01-01T12:35:30.000000Z"

        after_discovery_refresh = register_market_watch(
            store, chain="solana:mainnet", asset=asset(),
            trigger_type="DISCOVERY", trigger_id="discovery-again",
            trigger_timestamp_utc="2026-01-01T12:01:00Z",
            now_utc="2026-01-01T12:01:00Z", policy=pretrade_policy)
        assert after_discovery_refresh.trigger_type == "CANONICAL_TRADE"
        assert after_discovery_refresh.expires_at_utc == promoted.expires_at_utc
        assert len(store.list_triggers(discovery.watch_id)) == 3


def test_schedule_uses_previous_due_and_skips_missed_ticks_without_drift():
    assert next_scheduled_due(T0, "2026-01-01T12:00:07Z", 30) == \
        "2026-01-01T12:00:30.000000Z"
    assert next_scheduled_due(T0, "2026-01-01T12:01:01Z", 30) == \
        "2026-01-01T12:01:30.000000Z"


class Provider:
    def __init__(self, outcomes):
        self.outcomes = iter(outcomes)

    def acquire(self, watch, *, attempted_at_utc):
        value = next(self.outcomes)
        if isinstance(value, Exception):
            raise value
        return value


def test_success_failure_rate_limit_and_expiry_are_auditable(tmp_path):
    policy = TargetedMarketWatchPolicyV1(cadence_seconds=30, duration_seconds=90)
    with TargetedMarketWatchStoreV1(tmp_path / "watch.sqlite") as store:
        watch = register(store, policy=policy)
        outcomes = ["observation-1", RuntimeError("secret"),
                    MarketWatchRateLimitedError("secret")]
        provider = Provider(outcomes)
        for now in (T0, "2026-01-01T12:00:30Z", "2026-01-01T12:01:00Z"):
            run_targeted_market_watch_cycle(
                store, provider=provider, now_utc=now, policy=policy)
            if now == T0:
                assert store.get(watch.watch_id).next_due_at_utc == \
                    "2026-01-01T12:00:30.000000Z"
        current = store.get(watch.watch_id)
        assert (current.successful_observation_count,
                current.failed_attempt_count) == (1, 2)
        assert [row["status"] for row in store.list_attempts()] == [
            "SUCCESS", "FAILED", "RATE_LIMITED"]
        assert "secret" not in json.dumps(store.list_attempts())
        expired = run_targeted_market_watch_cycle(
            store, provider=provider, now_utc="2026-01-01T12:01:30Z", policy=policy)
        assert expired["expired"] == 1
        final = store.get(watch.watch_id)
        assert final.state == "EXPIRED"
        assert final.last_attempt_at_utc == "2026-01-01T12:01:30.000000Z"
        assert store.list_attempts()[-1]["status"] == "SKIPPED_EXPIRED"
        assert store.summary(now_utc="2026-01-01T12:02:00Z")["expired_watches"] == 1


def test_cancelled_watch_is_never_due():
    watch = create_targeted_market_watch(
        chain="solana:mainnet", asset=asset(), trigger_type="MANUAL",
        trigger_id="manual", trigger_timestamp_utc=T0, now_utc=T0)
    assert select_due_market_watches((cancel_market_watch(watch),), T0, 5) == ()


class FakeClient:
    def __init__(self, payload, *, returncode=0, stderr=""):
        self.payload, self.returncode, self.stderr, self.calls = (
            payload, returncode, stderr, [])

    def run(self, args):
        self.calls.append(args)
        return type("Response", (), {"payload": self.payload,
                                      "returncode": self.returncode,
                                      "stderr": self.stderr})()


def test_gmgn_adapter_preserves_price_time_across_identical_reads(tmp_path):
    payload = json.loads((FIXTURES / "gmgn_v1_sol_token_info.json").read_text())
    times = iter(("2026-01-01T11:59:30Z", "2026-01-01T12:00:05Z",
                  "2026-01-01T12:00:10Z", "2026-01-01T12:00:30Z", "2026-01-01T12:05:00Z"))
    connection = open_shadow_v1(tmp_path / "shadow.sqlite")
    try:
        collector = GMGNTokenInfoTargetedCollectorV1(
            connection, client=FakeClient(payload), now=lambda: next(times))
        watch = create_targeted_market_watch(
            chain="solana:mainnet", asset=asset(), trigger_type="MANUAL",
            trigger_id="manual", trigger_timestamp_utc=T0, now_utc=T0)
        ids = tuple(collector.acquire(watch, attempted_at_utc=attempted)
                    for attempted in (T0, "2026-01-01T12:00:05Z",
                                      "2026-01-01T12:00:10Z",
                                      "2026-01-01T12:00:30Z", "2026-01-01T12:05:00Z"))
        assert len(set(ids)) == 5
        result = materialize_cycle(connection, evidence_provenance_version=EVIDENCE_PROVENANCE_VERSION_V1)
        prices = load_fused_market_prices(
            connection, chain="solana:mainnet", asset_identifier=TOKEN)
        assert result.persisted == 5
        assert len(prices) == 4
        assert {item.observed_at_utc for item in prices} == {"2026-01-01T11:59:30.000000Z"}
        for horizon in (5, 10, 30, 300):
            outcome = evaluate_trade_market_outcome(
                trade(), prices, horizon, anchor_max_age_seconds=120,
                horizon_tolerance_seconds=0)
            assert outcome.anchor_timestamp_utc == "2026-01-01T11:59:30.000000Z"
            assert outcome.horizon_timestamp_utc is None
            assert "HORIZON_PRICE_MISSING" in outcome.reason_codes
    finally:
        connection.close()


def test_future_only_observation_cannot_become_historical_anchor(tmp_path):
    payload = json.loads((FIXTURES / "gmgn_v1_sol_token_info.json").read_text())
    connection = open_shadow_v1(tmp_path / "shadow.sqlite")
    try:
        watch = create_targeted_market_watch(
            chain="solana:mainnet", asset=asset(), trigger_type="MANUAL",
            trigger_id="manual", trigger_timestamp_utc=T0, now_utc=T0)
        GMGNTokenInfoTargetedCollectorV1(
            connection, client=FakeClient(payload),
            now=lambda: "2026-01-01T12:00:05Z").acquire(watch, attempted_at_utc=T0)
        materialize_cycle(connection)
        prices = load_fused_market_prices(connection, chain="solana:mainnet",
                                           asset_identifier=TOKEN)
        outcome = evaluate_trade_market_outcome(trade(), prices, 5)
        assert outcome.anchor_observation_id is None
        assert outcome.reason_codes == ("NO_ANCHOR_PRICE",)
    finally:
        connection.close()


def test_provider_independent_core_has_no_provider_or_chain_imports():
    path = ROOT / "src" / "m3m3" / "market_watch" / "targeted_v1.py"
    imports = [node for node in ast.walk(ast.parse(path.read_text()))
               if isinstance(node, (ast.Import, ast.ImportFrom))]
    text = "\n".join(ast.unparse(node).lower() for node in imports)
    assert "gmgn" not in text and "solana" not in text and "robinhood" not in text


def test_gmgn_targeted_collector_paces_consecutive_attempts(tmp_path):
    payload = json.loads((FIXTURES / "gmgn_v1_sol_token_info.json").read_text())
    delays, clock = [], [10.0]

    def sleep(seconds):
        delays.append(seconds)
        clock[0] += seconds

    connection = open_shadow_v1(tmp_path / "shadow.sqlite")
    try:
        # Capture time follows the fake clock; two real-clock captures inside
        # one Windows timer tick would share an observation id.
        collector = GMGNTokenInfoTargetedCollectorV1(
            connection, client=FakeClient(payload),
            now=lambda: f"2026-10-16T00:00:{clock[0]:06.3f}Z",
            min_interval=2.0, sleep=sleep, monotonic=lambda: clock[0])
        watch = create_targeted_market_watch(
            chain="solana:mainnet", asset=asset(), trigger_type="MANUAL",
            trigger_id="manual", trigger_timestamp_utc=T0, now_utc=T0)
        collector.acquire(watch, attempted_at_utc=T0)
        collector.acquire(watch, attempted_at_utc=T0)
        assert delays == [pytest.approx(2.0)]
    finally:
        connection.close()


def test_gmgn_adapter_recognizes_rate_limit_without_observation(tmp_path):
    connection = open_shadow_v1(tmp_path / "shadow.sqlite")
    try:
        watch = create_targeted_market_watch(
            chain="solana:mainnet", asset=asset(), trigger_type="MANUAL",
            trigger_id="manual", trigger_timestamp_utc=T0, now_utc=T0)
        collector = GMGNTokenInfoTargetedCollectorV1(
            connection, client=FakeClient({}, returncode=1, stderr="HTTP 429 rate limit"))
        with pytest.raises(MarketWatchRateLimitedError):
            collector.acquire(watch, attempted_at_utc=T0)
        assert connection.execute(
            "SELECT COUNT(*) FROM shadow_v1_observations").fetchone()[0] == 0
    finally:
        connection.close()


def test_cli_manual_register_and_providerless_once_do_not_create_network_traffic(
        tmp_path, capsys):
    watch_db = tmp_path / "watch.sqlite"
    assert watcher_cli([
        "register", "--watch-db", str(watch_db), "--chain", "sol",
        "--asset", TOKEN, "--trigger-id", "manual-test"]) == 0
    registered = json.loads(capsys.readouterr().out)
    assert registered["trigger_type"] == "MANUAL"
    assert watcher_cli(["once", "--watch-db", str(watch_db)]) == 0
    cycle = json.loads(capsys.readouterr().out)
    assert cycle["cycle"]["attempted"] == 0
