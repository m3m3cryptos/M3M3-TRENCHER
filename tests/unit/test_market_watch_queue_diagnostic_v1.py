from __future__ import annotations

from m3m3.events.canonical_trade_v1 import CanonicalAssetReferenceV1
from m3m3.events.targeted_market_watch_v1 import (
    TargetedMarketWatchAttemptV1,
    TargetedMarketWatchPolicyV1,
)
from m3m3.market_watch.queue_diagnostic_v1 import (
    evaluate_queue_database,
    main,
)
from m3m3.market_watch.targeted_v1 import (
    apply_market_watch_attempt,
    register_market_watch,
)
from m3m3.storage.targeted_market_watch_v1 import TargetedMarketWatchStoreV1


T0 = "2026-01-01T12:00:00Z"


def asset(value: str) -> CanonicalAssetReferenceV1:
    return CanonicalAssetReferenceV1.token(value)


def test_queue_diagnostic_is_read_only_and_splits_recent_lag_by_lane(tmp_path):
    path = tmp_path / "market-watches.sqlite3"
    policy = TargetedMarketWatchPolicyV1(
        cadence_seconds=60,
        duration_seconds=600,
        max_active_watches=10,
        max_attempts_per_cycle=2,
    )
    with TargetedMarketWatchStoreV1(path) as store:
        pretrade = register_market_watch(
            store,
            chain="solana:mainnet",
            asset=asset("pretrade-token"),
            trigger_type="DISCOVERY",
            trigger_id="discovery-1",
            trigger_timestamp_utc=T0,
            now_utc=T0,
            policy=policy,
        )
        canonical = register_market_watch(
            store,
            chain="solana:mainnet",
            asset=asset("canonical-token"),
            trigger_type="CANONICAL_TRADE",
            trigger_id="trade-1",
            trigger_timestamp_utc=T0,
            now_utc=T0,
            policy=policy,
        )

        pretrade_attempt = TargetedMarketWatchAttemptV1(
            pretrade.watch_id,
            pretrade.next_due_at_utc,
            "2026-01-01T12:02:30Z",
            "SUCCESS",
            "obs-pretrade",
            None,
        )
        store.record_attempt(
            apply_market_watch_attempt(pretrade, pretrade_attempt),
            pretrade_attempt,
        )

        canonical_attempt = TargetedMarketWatchAttemptV1(
            canonical.watch_id,
            canonical.next_due_at_utc,
            "2026-01-01T12:00:30Z",
            "SUCCESS",
            "obs-canonical",
            None,
        )
        store.record_attempt(
            apply_market_watch_attempt(canonical, canonical_attempt),
            canonical_attempt,
        )

    before = path.read_bytes()
    report = evaluate_queue_database(
        path,
        now_utc="2026-01-01T12:03:10Z",
        max_attempts_per_cycle=1,
        recent_window_seconds=600,
    )

    assert report["status"] == "OK"
    assert report["read_only"] is True
    assert report["active"] == {
        "total": 2,
        "pretrade": 1,
        "canonical": 1,
    }
    assert report["current_queue"]["due_total"] == 2
    assert report["current_queue"]["selected"] == 1
    assert report["current_queue"]["deferred_total"] == 1
    assert report["pretrade_pressure_snapshot"]["state"] == "PRESSURE"

    recent = report["recent_attempts"]
    assert recent["count"] == 2
    assert recent["status_counts"] == {"SUCCESS": 2}
    assert recent["due_lag_pretrade"]["count"] == 1
    assert recent["due_lag_pretrade"]["p50_seconds"] == 150
    assert recent["due_lag_pretrade"]["gt_120_seconds"] == 1
    assert recent["due_lag_canonical"]["count"] == 1
    assert recent["due_lag_canonical"]["p50_seconds"] == 30
    assert recent["due_lag_canonical"]["gt_60_seconds"] == 0
    assert recent["due_lag_success_pretrade"]["count"] == 1
    assert recent["due_lag_success_pretrade"]["p50_seconds"] == 150
    assert recent["due_lag_success_canonical"]["count"] == 1
    assert recent["due_lag_success_canonical"]["p50_seconds"] == 30
    assert recent["due_lag_expired_pretrade"]["count"] == 0
    assert recent["due_lag_expired_canonical"]["count"] == 0
    assert path.read_bytes() == before


def test_attempt_since_utc_excludes_pre_cutoff_attempts(tmp_path):
    path = tmp_path / "market-watches.sqlite3"
    policy = TargetedMarketWatchPolicyV1(
        cadence_seconds=60,
        duration_seconds=600,
        max_active_watches=10,
        max_attempts_per_cycle=2,
    )
    with TargetedMarketWatchStoreV1(path) as store:
        canonical = register_market_watch(
            store,
            chain="solana:mainnet",
            asset=asset("canonical-token"),
            trigger_type="CANONICAL_TRADE",
            trigger_id="trade-1",
            trigger_timestamp_utc=T0,
            now_utc=T0,
            policy=policy,
        )
        early = TargetedMarketWatchAttemptV1(
            canonical.watch_id,
            canonical.next_due_at_utc,
            "2026-01-01T12:00:30Z",
            "SUCCESS",
            "obs-early",
            None,
        )
        store.record_attempt(
            apply_market_watch_attempt(canonical, early),
            early,
        )

        pretrade = register_market_watch(
            store,
            chain="solana:mainnet",
            asset=asset("pretrade-token"),
            trigger_type="DISCOVERY",
            trigger_id="discovery-1",
            trigger_timestamp_utc=T0,
            now_utc=T0,
            policy=policy,
        )
        late = TargetedMarketWatchAttemptV1(
            pretrade.watch_id,
            pretrade.next_due_at_utc,
            "2026-01-01T12:02:00Z",
            "SUCCESS",
            "obs-late",
            None,
        )
        store.record_attempt(
            apply_market_watch_attempt(pretrade, late),
            late,
        )

    report = evaluate_queue_database(
        path,
        now_utc="2026-01-01T12:03:00Z",
        attempt_since_utc="2026-01-01T12:01:00Z",
        recent_window_seconds=600,
    )

    assert report["attempt_since_utc"] == "2026-01-01T12:01:00.000000Z"
    assert report["attempt_window_start_utc"] == (
        "2026-01-01T12:01:00.000000Z"
    )
    recent = report["recent_attempts"]
    assert recent["count"] == 1
    assert recent["status_counts"] == {"SUCCESS": 1}
    assert recent["due_lag_pretrade"]["count"] == 1
    assert recent["due_lag_canonical"]["count"] == 0


def test_recent_attempt_lane_is_reconstructed_at_attempt_time(tmp_path):
    path = tmp_path / "market-watches.sqlite3"
    policy = TargetedMarketWatchPolicyV1(
        cadence_seconds=60,
        duration_seconds=600,
        max_active_watches=10,
        max_attempts_per_cycle=2,
    )
    with TargetedMarketWatchStoreV1(path) as store:
        watch = register_market_watch(
            store,
            chain="solana:mainnet",
            asset=asset("promoted-token"),
            trigger_type="DISCOVERY",
            trigger_id="discovery-1",
            trigger_timestamp_utc=T0,
            now_utc=T0,
            policy=policy,
        )
        first = TargetedMarketWatchAttemptV1(
            watch.watch_id,
            watch.next_due_at_utc,
            "2026-01-01T12:00:20Z",
            "SUCCESS",
            "obs-1",
            None,
        )
        store.record_attempt(apply_market_watch_attempt(watch, first), first)

        promoted = register_market_watch(
            store,
            chain="solana:mainnet",
            asset=asset("promoted-token"),
            trigger_type="CANONICAL_TRADE",
            trigger_id="trade-1",
            trigger_timestamp_utc="2026-01-01T12:00:40Z",
            now_utc="2026-01-01T12:00:40Z",
            policy=policy,
        )
        second = TargetedMarketWatchAttemptV1(
            promoted.watch_id,
            promoted.next_due_at_utc,
            "2026-01-01T12:01:10Z",
            "SUCCESS",
            "obs-2",
            None,
        )
        store.record_attempt(apply_market_watch_attempt(promoted, second), second)

    report = evaluate_queue_database(
        path,
        now_utc="2026-01-01T12:02:00Z",
        recent_window_seconds=600,
    )
    recent = report["recent_attempts"]
    assert recent["due_lag_pretrade"]["count"] == 1
    assert recent["due_lag_canonical"]["count"] == 1


def test_cli_rejects_missing_watch_database_without_creating_it(tmp_path, capsys):
    path = tmp_path / "missing.sqlite3"

    result = main(["--watch-db", str(path)])

    assert result == 2
    assert not path.exists()
    assert '"status":"REJECTED"' in capsys.readouterr().out
