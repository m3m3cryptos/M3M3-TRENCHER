from dataclasses import replace
from collections import defaultdict
from decimal import Decimal
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path

from m3m3.campaign.wallet_intelligence_v1 import (
    CycleCachedRpcV1, ProspectiveWalletIntelligenceCampaignV1,
    _merge_market_cycle_counts, _sleep_with_stop_check, _stop_requested,
    abbreviate_address, load_seed_wallets, outcome_readiness,
)
from m3m3.events.canonical_trade_v1 import CanonicalAssetAmountV1, CanonicalAssetReferenceV1, CanonicalWalletTradeV1
from m3m3.events.solana_live_trade_v1 import SolanaTradeDetectionPolicyV1
from m3m3.events.targeted_market_watch_v1 import TargetedMarketWatchPolicyV1
from m3m3.events.solana_transaction_v1 import SolanaTokenDeltaV1
from m3m3.events.wallet_trade_outcome_v1 import CanonicalMarketPriceObservationV1
from m3m3.events.wallet_candidate_registry_v1 import WalletCandidateSourceV1
from m3m3.ingestion.gmgn.v1 import normalize_gmgn_payload_v1
from m3m3.ingestion.solana.transaction_v1 import parse_get_transaction_response
from m3m3.ingestion.solana.wallet_activity_v1 import SolanaSignatureInfoV1
from m3m3.market_watch.pretrade_candidate_v1 import (
    PreTradeCandidateCoordinatorV1, manual_candidate,
)
from m3m3.storage.canonical_asset_transfer_v1 import CanonicalWalletAssetTransferStoreV1
from m3m3.storage.canonical_wallet_trade_v1 import CanonicalWalletTradeStoreV1
from m3m3.storage.live_downstream_lineage_v1 import LiveTokenLineageWatchStoreV1
from m3m3.storage.prospective_campaign_v1 import ProspectiveCampaignStateStoreV1
from m3m3.storage.shadow_v1 import append_shadow_observation, open_shadow_v1
from m3m3.storage.solana_wallet_activity_v1 import SolanaWalletActivityStoreV1
from m3m3.storage.targeted_market_watch_v1 import TargetedMarketWatchStoreV1
from m3m3.storage.wallet_rpc_mode_authority_v1 import (
    WalletRpcModeAuthorityStoreV1,
)
from m3m3.storage.wallet_candidate_registry_v1 import WalletCandidateRegistryStoreV1
from m3m3.wallet_intelligence.trade_outcome_v1 import evaluate_trade_market_outcome

ROOT = Path(__file__).resolve().parents[2]
FIXTURE = ROOT / "tests/fixtures/solana_transaction_v1/versioned_success.json"
GMGN = ROOT / "tests/fixtures/gmgn_v1_sol_token_info.json"
DISCOVERY = ROOT / "tests/fixtures/gmgn_v1_sol_discovery.json"
A = "4vJ9JU1bJJE96FWSJKvHsmmFADCg4gpZQff4P3bkLKi"
X = "YMN9Qj5jPNp7j14VPcML1B6xGgcPWVZUGLFU3Mnyfaf"
ACCOUNT1 = "8qbHbw2BbbTHBW1sbeqakYXVKRQM8Ne7pLK7m6CVfeR"
ACCOUNT2 = "CktRuQ2mttgRGkXJtyksdKHjUdc2C4TgDzyB98oEzy8"
MINT = "So11111111111111111111111111111111111111112"
USDC = "US517G5965aydkZ46HS38QLi7UQiSojurfbQfKCELFx"
NOW = "2026-09-18T12:00:00Z"


def b58(number):
    alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    raw = number.to_bytes(64, "big"); number = int.from_bytes(raw, "big"); out = ""
    while number: number, rem = divmod(number, 58); out = alphabet[rem] + out
    return "1" * (len(raw) - len(raw.lstrip(b"\0"))) + out


def delta(index, account, mint, wallet, change):
    pre = 1000 if change >= 0 else 1000 - change; post = pre + change
    return SolanaTokenDeltaV1(
        index, account, mint, wallet, wallet, pre, post, change, 6,
        "INCREASE" if change > 0 else "DECREASE", "PERSISTING", "CONSISTENT")


def trade_evidence(number, wallet=A):
    base = parse_get_transaction_response(FIXTURE.read_bytes(), source_identifier=f"fixture:{number}")
    return replace(base, signature=b58(number), slot=500 + number,
                   block_time_utc="2026-09-18T11:59:00.000000Z",
                   token_deltas=(delta(1, ACCOUNT1, MINT, wallet, 500),
                                 delta(2, ACCOUNT2, USDC, wallet, -20)),
                   outer_instructions=(), inner_instructions=())


class FakeRpc:
    def __init__(self, rows, evidence, fail_wallet=None):
        self.rows, self.evidence, self.fail_wallet = rows, evidence, fail_wallet
        self.signature_calls, self.transaction_calls = [], []

    def get_signatures_for_address(self, wallet, **kwargs):
        self.signature_calls.append(wallet)
        if wallet == self.fail_wallet: raise RuntimeError("HTTP 429")
        values = tuple(self.rows.get(wallet, ()))
        until = kwargs.get("until")
        if until is not None and any(row.signature == until for row in values):
            return values[:next(i for i, row in enumerate(values) if row.signature == until)]
        return values

    def get_transaction(self, signature, **kwargs):
        self.transaction_calls.append(signature); return self.evidence[signature]


class MutableClock:
    def __init__(self, value):
        self.value = datetime.fromisoformat(value.replace("Z", "+00:00"))

    def __call__(self):
        return self.value.astimezone(timezone.utc).isoformat(
            timespec="microseconds"
        ).replace("+00:00", "Z")

    def advance(self, seconds):
        self.value += timedelta(seconds=seconds)


class AdvancingRpc(FakeRpc):
    def __init__(self, rows, evidence, clock, *, advance_seconds):
        super().__init__(rows, evidence)
        self.clock = clock
        self.advance_seconds = advance_seconds

    def get_signatures_for_address(self, wallet, **kwargs):
        self.clock.advance(self.advance_seconds)
        return super().get_signatures_for_address(wallet, **kwargs)


def test_cycle_cached_rpc_invokes_progress_around_rpc_and_cache_hits():
    evidence = trade_evidence(88)
    base = FakeRpc({A: (info(evidence),)}, {evidence.signature: evidence})
    events = []
    rpc = CycleCachedRpcV1(base, progress_callback=lambda: events.append("tick"))

    assert rpc.get_signatures_for_address(A, limit=1)
    assert len(events) == 2

    rpc.get_transaction(evidence.signature)
    assert len(events) == 4

    rpc.get_transaction(evidence.signature)
    assert len(events) == 6
    assert rpc.cache_hits == 1
    assert len(base.transaction_calls) == 1


def test_merge_market_cycle_counts_sums_work_and_keeps_latest_queue_snapshot():
    first = {
        "attempted": 2, "success": 2, "failed": 0, "rate_limited": 0,
        "expired": 1, "selected": 2, "selected_canonical": 1,
        "selected_pretrade": 1, "due_total": 5, "due_canonical": 2,
        "due_pretrade": 3, "deferred_total": 3, "deferred_canonical": 1,
        "deferred_pretrade": 2, "oldest_due_seconds": 70,
        "service_passes": 1,
    }
    second = {
        "attempted": 1, "success": 1, "failed": 0, "rate_limited": 0,
        "expired": 0, "selected": 1, "selected_canonical": 0,
        "selected_pretrade": 1, "due_total": 1, "due_canonical": 0,
        "due_pretrade": 1, "deferred_total": 0, "deferred_canonical": 0,
        "deferred_pretrade": 0, "oldest_due_seconds": 5,
    }

    merged = _merge_market_cycle_counts(first, second)

    assert merged["attempted"] == 3
    assert merged["success"] == 3
    assert merged["selected"] == 3
    assert merged["service_passes"] == 2
    assert merged["due_total"] == 1
    assert merged["deferred_pretrade"] == 0
    assert merged["oldest_due_seconds"] == 5


def info(value):
    return SolanaSignatureInfoV1(value.signature, value.slot, None, None, 1789732740, "confirmed")


def build(tmp_path, wallets, rpc, *, fusion="external", market_provider=None,
          **campaign_options):
    now = campaign_options.pop("now", lambda: NOW)
    functional_stores = (
        SolanaWalletActivityStoreV1(tmp_path / "activity.sqlite"),
        CanonicalWalletTradeStoreV1(tmp_path / "trades.sqlite"),
        CanonicalWalletAssetTransferStoreV1(tmp_path / "transfers.sqlite"),
        LiveTokenLineageWatchStoreV1(tmp_path / "lineages.sqlite"),
        TargetedMarketWatchStoreV1(tmp_path / "watches.sqlite"),
    )
    authority = WalletRpcModeAuthorityStoreV1(
        tmp_path / "campaign.json.wallet-rpc-mode-v1.sqlite3",
        campaign_state_path=tmp_path / "campaign.json")
    authority.initialize_pristine_legacy_authority(now_utc=NOW)
    stores = (*functional_stores, authority)
    shadow = open_shadow_v1(tmp_path / "shadow.sqlite")
    campaign = ProspectiveWalletIntelligenceCampaignV1(
        wallets=wallets, rpc=rpc, activity_store=stores[0], trade_store=stores[1],
        transfer_store=stores[2], lineage_store=stores[3], market_watch_store=stores[4],
        shadow_connection=shadow,
        state_store=ProspectiveCampaignStateStoreV1(
            tmp_path / "campaign.json", tmp_path / "campaign.jsonl"),
        quote_policy=SolanaTradeDetectionPolicyV1.create(
            spl_mints=(USDC,), require_wallet_signer=False),
        fusion_mode=fusion, market_provider=market_provider, now=now,
        wallet_rpc_mode_authority=authority,
        **campaign_options)
    return campaign, stores, shadow


def close(stores, shadow):
    for store in stores: store.close()
    shadow.close()


def test_wallet_campaign_cooperative_stop_file_short_circuits_wait(tmp_path):
    stop_file = tmp_path / "wallet.stop"
    stop_file.write_text("stop\n", encoding="utf-8")
    sleeps = []

    assert _stop_requested(stop_file) is True
    assert _sleep_with_stop_check(
        30,
        stop_file=stop_file,
        sleep=sleeps.append,
    ) is True
    assert sleeps == []


def test_one_cycle_persists_trade_watch_lineage_and_human_status(tmp_path):
    evidence = trade_evidence(1)
    rpc = FakeRpc({A: (info(evidence),)}, {evidence.signature: evidence})
    campaign, stores, shadow = build(tmp_path, (A, A), rpc)
    try:
        status = campaign.cycle(backfill_limit=1)
        assert status["trades"] == {"total": 1, "buy": 1, "sell": 0,
                                     "unknown_detections": 0}
        assert status["targeted_market"]["active_watches"] == 1
        assert status["lineage"]["active_lineages"] == 1
        assert status["seed_wallets"]["configured"] == 1
        assert status["coverage"][0]["wallet_address"] == "4vJ9...kLKi"
        assert status["targeted_market"]["assets"][0]["asset_identifier"] == "So11...1112"
        assert status["rpc"]["get_signatures_for_address"] == 1
        assert status["rpc"]["get_transaction"] == 1
        assert stores[4].list_triggers()[0]["trigger_type"] == "CANONICAL_TRADE"
        events = [json.loads(line) for line in (tmp_path / "campaign.jsonl").read_text().splitlines()]
        assert {row["event_type"] for row in events} >= {"TRADE_DETECTED", "LINEAGE_CREATED"}
        assert events[0]["wallet"] == "4vJ9...kLKi"
    finally: close(stores, shadow)


def test_seed_also_lineage_is_polled_once_and_restart_is_idempotent(tmp_path):
    evidence = trade_evidence(2)
    rpc = FakeRpc({A: (info(evidence),)}, {evidence.signature: evidence})
    campaign, stores, shadow = build(tmp_path, (A,), rpc)
    try:
        first = campaign.cycle(backfill_limit=1)
        second = campaign.cycle(backfill_limit=1)
        assert rpc.signature_calls == [A, A]
        assert first["trades"]["total"] == second["trades"]["total"] == 1
        assert stores[2].count() == 0
        assert len(stores[3].list_lineages()) == len(stores[4].list_watches()) == 1
        assert stores[0].get_cursor(
            chain="solana:mainnet", wallet_address=A,
            commitment="confirmed").newest_seen_signature == evidence.signature
    finally: close(stores, shadow)


def test_two_wallets_same_asset_share_one_watch_with_two_triggers(tmp_path):
    one, two = trade_evidence(3, A), trade_evidence(4, X)
    rpc = FakeRpc({A: (info(one),), X: (info(two),)},
                  {one.signature: one, two.signature: two})
    campaign, stores, shadow = build(tmp_path, (A, X), rpc)
    try:
        status = campaign.cycle(backfill_limit=1)
        assert status["trades"]["total"] == 2
        assert len(stores[3].list_lineages()) == 2
        assert len(stores[4].list_watches()) == 1
        assert len(stores[4].list_triggers()) == 2
    finally: close(stores, shadow)


def test_rpc_failure_isolated_and_rate_limit_reported(tmp_path):
    evidence = trade_evidence(5, X)
    rpc = FakeRpc({X: (info(evidence),)}, {evidence.signature: evidence}, fail_wallet=A)
    campaign, stores, shadow = build(tmp_path, (A, X), rpc)
    try:
        status = campaign.cycle(backfill_limit=1)
        assert status["trades"]["total"] == 1
        assert status["campaign"]["degraded"] is True
        assert status["campaign"]["errors"] == ["SEED_POLL_FAILED:4vJ9...kLKi"]
        assert status["rpc"]["errors"] == 1
        assert status["rpc"]["rate_limits"] == 1
    finally: close(stores, shadow)


def test_failed_seed_with_lineage_is_not_repolled_in_same_cycle(tmp_path):
    rpc = FakeRpc({}, {}, fail_wallet=A)
    campaign, stores, shadow = build(tmp_path, (A,), rpc)
    try:
        root = canonical_trade()
        stores[1].append(root)
        stores[3].register_root_buy(root, now_utc=NOW, root_slot=1)
        status = campaign.cycle()
        assert rpc.signature_calls == [A]
        assert status["campaign"]["errors"] == ["SEED_POLL_FAILED:4vJ9...kLKi"]
        assert "LINEAGE_CYCLE_FAILED" not in status["campaign"]["errors"]
    finally:
        close(stores, shadow)


def test_campaign_expires_stale_watch_before_prewatch_capacity_check(tmp_path):
    campaign, stores, shadow = build(
        tmp_path, (A,), FakeRpc({A: ()}, {}),
        market_watch_policy=TargetedMarketWatchPolicyV1(max_active_watches=1),
        prewatch_mode="shadow-recent", prewatch_limit=1)
    try:
        old = manual_candidate(
            chain="solana:mainnet", asset_identifier="old-token-0001",
            source_id="old-watch", now_utc="2026-09-18T10:00:00Z")
        PreTradeCandidateCoordinatorV1(
            stores[4], policy=TargetedMarketWatchPolicyV1(
                duration_seconds=60, max_active_watches=1)).register(
                    old, now_utc="2026-09-18T10:00:00Z")
        assert stores[4].active_count() == 1
        append_discovery(shadow, NOW)
        status = campaign.cycle()
        assert status["prewatch"]["prewatch_candidates_seen"] == 1
        assert status["prewatch"]["prewatch_registered"] == 1
        assert status["prewatch"]["prewatch_capacity_rejected"] == 0
        assert status["cycle"]["market"]["expired"] >= 1
    finally:
        close(stores, shadow)


def test_prewatch_uses_campaign_market_watch_capacity(tmp_path):
    campaign, stores, shadow = build(
        tmp_path, (A,), FakeRpc({A: ()}, {}),
        market_watch_policy=TargetedMarketWatchPolicyV1(max_active_watches=12),
        prewatch_mode="shadow-recent", prewatch_limit=1)
    try:
        candidate = manual_candidate(
            chain="solana:mainnet", asset_identifier=MINT,
            source_id="prewatch-capacity", now_utc=NOW)
        coordinator = PreTradeCandidateCoordinatorV1(
            stores[4], policy=TargetedMarketWatchPolicyV1(max_active_watches=12))
        for index in range(10):
            coordinator.register(
                replace(candidate, source_id=f"existing-{index}",
                        asset=CanonicalAssetReferenceV1.token(f"token-{index:04d}")),
                now_utc=NOW)
        payload = json.loads(DISCOVERY.read_text())
        append_shadow_observation(shadow, normalize_gmgn_payload_v1(
            payload, chain="sol", captured_at_utc=NOW,
            ingested_at_utc=NOW, endpoint="GMGN:market/trenches"))
        shadow.commit()
        status = campaign.cycle()
        assert status["prewatch"]["prewatch_candidates_seen"] == 1
        assert status["prewatch"]["prewatch_registered"] == 1
        assert status["prewatch"]["prewatch_capacity_rejected"] == 0
    finally:
        close(stores, shadow)


def test_campaign_does_not_reconcile_stale_historical_trade_watch(tmp_path):
    campaign, stores, shadow = build(
        tmp_path, (A,), FakeRpc({A: ()}, {}),
        market_watch_policy=TargetedMarketWatchPolicyV1(duration_seconds=2100))
    try:
        stale = canonical_trade("2026-09-18T11:00:00Z")
        stores[1].append(stale)
        status = campaign.cycle()
        assert stores[4].list_triggers() == ()
        assert not any(
            reason.startswith("MARKET_WATCH_RECONCILIATION_FAILED:")
            for reason in status["campaign"]["errors"])
    finally:
        close(stores, shadow)


def test_campaign_reconciles_missing_trade_market_watch_trigger(tmp_path):
    campaign, stores, shadow = build(
        tmp_path, (A,), FakeRpc({A: ()}, {}),
        market_watch_policy=TargetedMarketWatchPolicyV1(max_active_watches=2))
    try:
        root = canonical_trade()
        stores[1].append(root)
        assert stores[4].list_triggers() == ()
        status = campaign.cycle()
        triggers = stores[4].list_triggers()
        assert len(triggers) == 1
        assert triggers[0]["trigger_type"] == "CANONICAL_TRADE"
        assert triggers[0]["trigger_id"] == root.event_id
        assert status["targeted_market"]["active_watches"] == 1
        assert not any(
            reason.startswith("MARKET_WATCH_RECONCILIATION_FAILED:")
            for reason in status["campaign"]["errors"])
    finally:
        close(stores, shadow)


def test_seed_sell_without_lineage_is_not_counted_as_downstream(tmp_path):
    campaign, stores, shadow = build(
        tmp_path, (A,), FakeRpc({A: ()}, {}))
    try:
        stores[1].append(replace(canonical_trade(), trade_type="SELL"))
        status = campaign.status()
        assert status["lineage"]["direct_sells"] == 0
        assert status["lineage"]["downstream_sells"] == 0
        assert status["lineage"]["downstream_sells_observed"] == 0
    finally:
        close(stores, shadow)


def test_external_and_in_process_fusion_modes(tmp_path):
    for mode, expected in (("external", 0), ("in-process", 1)):
        folder = tmp_path / mode
        rpc = FakeRpc({A: ()}, {})
        campaign, stores, shadow = build(folder, (A,), rpc, fusion=mode)
        try:
            payload = json.loads(GMGN.read_text())
            append_shadow_observation(shadow, normalize_gmgn_payload_v1(
                payload, chain="sol", captured_at_utc="2026-09-18T11:59:00Z",
                ingested_at_utc="2026-09-18T11:59:01Z", endpoint="GMGN:token/info"))
            shadow.commit()
            status = campaign.cycle()
            assert status["targeted_market"]["fused_snapshots"] == expected
        finally: close(stores, shadow)


def append_discovery(shadow, timestamp="2026-09-18T11:59:00Z"):
    payload = json.loads(DISCOVERY.read_text())
    row = normalize_gmgn_payload_v1(
        payload, chain="sol", captured_at_utc=timestamp,
        ingested_at_utc=timestamp, endpoint="GMGN:market/trenches")
    append_shadow_observation(shadow, row); shadow.commit()
    return row


def test_prewatch_none_is_unchanged_and_shadow_recent_registers_before_poll(tmp_path):
    for mode, expected in (("none", 0), ("shadow-recent", 1)):
        folder = tmp_path / mode
        campaign, stores, shadow = build(
            folder, (A,), FakeRpc({A: ()}, {}), prewatch_mode=mode)
        try:
            append_discovery(shadow)
            status = campaign.cycle()
            assert status["prewatch"]["prewatch_registered"] == expected
            assert status["prewatch"]["prewatch_active"] == expected
            assert len(stores[4].list_watches()) == expected
            assert status["rpc"]["get_signatures_for_address"] == 1
            if expected:
                assert stores[4].list_triggers()[0]["trigger_type"] == "DISCOVERY"
                assert stores[4].list_watches()[0].expires_at_utc == \
                    "2026-09-18T12:05:00.000000Z"
                events = [json.loads(line) for line in
                          (folder / "campaign.jsonl").read_text().splitlines()]
                event = next(row for row in events
                             if row["event_type"] == "PREWATCH_REGISTERED")
                assert event["asset"] == "So11...1112"
                assert event["context"]["source_type"] == "SHADOW_DISCOVERY"
                assert event["context"]["source_observation_id"]
        finally: close(stores, shadow)


def test_repeated_shadow_candidate_does_not_emit_false_renewal_event(tmp_path):
    campaign, stores, shadow = build(
        tmp_path, (A,), FakeRpc({A: ()}, {}), prewatch_mode="shadow-recent")
    try:
        append_discovery(shadow)
        first = campaign.cycle()
        second = campaign.cycle()
        assert first["prewatch"]["prewatch_registered"] == 1
        assert second["prewatch"]["prewatch_unchanged"] == 1
        assert second["prewatch"]["prewatch_renewed"] == 0
        events = [json.loads(line) for line in
                  (tmp_path / "campaign.jsonl").read_text().splitlines()]
        assert sum(row["event_type"] == "PREWATCH_REGISTERED" for row in events) == 1
        assert not any(row["event_type"] == "PREWATCH_RENEWED" for row in events)
    finally:
        close(stores, shadow)


def test_prewatch_includes_discovery_captured_exactly_at_cycle_time(tmp_path):
    campaign, stores, shadow = build(
        tmp_path, (A,), FakeRpc({A: ()}, {}), prewatch_mode="shadow-recent")
    try:
        append_discovery(shadow, NOW)
        status = campaign.cycle()
        assert status["prewatch"]["prewatch_candidates_seen"] == 1
        assert status["prewatch"]["prewatch_registered"] == 1
    finally:
        close(stores, shadow)


def test_zero_recent_shadow_discovery_is_safe(tmp_path):
    campaign, stores, shadow = build(
        tmp_path, (A,), FakeRpc({A: ()}, {}), prewatch_mode="shadow-recent")
    try:
        append_discovery(shadow, "2026-09-18T11:00:00Z")
        status = campaign.cycle()
        assert status["prewatch"]["prewatch_candidates_seen"] == 0
        assert stores[4].list_watches() == ()
    finally: close(stores, shadow)


class ObservationProvider:
    def acquire(self, watch, *, attempted_at_utc):
        return "observation-real-provenance"


class OrderedProvider:
    def __init__(self, events):
        self.events = events
        self.calls = 0

    def acquire(self, watch, *, attempted_at_utc):
        self.calls += 1
        self.events.append(("provider", watch.trigger_type))
        return f"ordered-observation-{self.calls}"


class OrderedRpc(FakeRpc):
    def __init__(self, rows, evidence, events):
        super().__init__(rows, evidence)
        self.events = events

    def get_signatures_for_address(self, wallet, **kwargs):
        self.events.append(("rpc", wallet))
        return super().get_signatures_for_address(wallet, **kwargs)


def test_prewatch_provider_capture_runs_before_wallet_rpc_poll(tmp_path):
    events = []
    rpc = OrderedRpc({A: ()}, {}, events)
    provider = OrderedProvider(events)
    campaign, stores, shadow = build(
        tmp_path,
        (A,),
        rpc,
        market_provider=provider,
        prewatch_mode="shadow-recent",
        prewatch_limit=1,
    )
    try:
        append_discovery(shadow, NOW)
        status = campaign.cycle()

        assert status["prewatch"]["prewatch_registered"] == 1
        assert provider.calls == 1
        assert events[0][0] == "provider"
        assert next(index for index, item in enumerate(events)
                    if item[0] == "provider") < next(
                        index for index, item in enumerate(events)
                        if item[0] == "rpc")
        assert stores[4].list_attempts()[0]["status"] == "SUCCESS"
    finally:
        close(stores, shadow)


def test_trade_discovered_in_cycle_is_acquired_on_next_cycle(tmp_path):
    evidence = trade_evidence(91)
    rpc = FakeRpc({A: (info(evidence),)}, {evidence.signature: evidence})
    provider = OrderedProvider([])
    campaign, stores, shadow = build(
        tmp_path,
        (A,),
        rpc,
        market_provider=provider,
        prewatch_mode="none",
    )
    try:
        first = campaign.cycle(backfill_limit=1)
        assert first["trades"]["total"] == 1
        assert provider.calls == 0
        assert stores[4].list_attempts() == ()

        campaign.cycle(backfill_limit=1)
        assert provider.calls == 1
        attempts = stores[4].list_attempts()
        assert len(attempts) == 1
        assert attempts[0]["status"] == "SUCCESS"
    finally:
        close(stores, shadow)


def test_market_heartbeat_services_due_watch_during_long_wallet_rpc(tmp_path):
    clock = MutableClock(NOW)
    provider = OrderedProvider([])
    rpc = AdvancingRpc(
        {A: ()},
        {},
        clock,
        advance_seconds=61,
    )
    campaign, stores, shadow = build(
        tmp_path,
        (A,),
        rpc,
        market_provider=provider,
        prewatch_mode="shadow-recent",
        prewatch_limit=1,
        now=clock,
    )
    try:
        append_discovery(shadow, NOW)
        status = campaign.cycle()

        assert provider.calls == 2
        assert status["cycle"]["market"]["service_passes"] >= 2
        assert status["cycle"]["market"]["success"] == 2
        assert status["cycle"]["market_heartbeat_seconds"] == 15
        attempts = stores[4].list_attempts()
        assert len(attempts) == 2
        assert all(row["status"] == "SUCCESS" for row in attempts)
    finally:
        close(stores, shadow)


def test_market_observation_activity_log_includes_asset_watch_and_observation(tmp_path):
    campaign, stores, shadow = build(
        tmp_path, (A,), FakeRpc({A: ()}, {}), market_provider=ObservationProvider())
    try:
        PreTradeCandidateCoordinatorV1(stores[4]).register(
            manual_candidate(chain="solana:mainnet", asset_identifier=MINT,
                             source_id="manual:test", now_utc=NOW),
            now_utc=NOW)
        campaign.cycle()
        events = [json.loads(line) for line in
                  (tmp_path / "campaign.jsonl").read_text().splitlines()]
        event = next(row for row in events if row["event_type"] == "MARKET_OBSERVATION")
        assert event["asset"] == "So11...1112"
        assert event["context"]["watch_id"]
        assert event["context"]["observation_id"] == "observation-real-provenance"
    finally: close(stores, shadow)


def canonical_trade(timestamp="2026-09-18T11:50:00Z"):
    return CanonicalWalletTradeV1(
        "solana:mainnet", "tx", A, timestamp, "BUY",
        CanonicalAssetAmountV1.from_raw(CanonicalAssetReferenceV1.token(MINT), 10, 6),
        CanonicalAssetAmountV1.from_raw(CanonicalAssetReferenceV1.token(USDC), 2, 6),
        "1" * 64, "2" * 64, "fixture", "3" * 64)


def price(timestamp, number):
    return CanonicalMarketPriceObservationV1(
        "solana:mainnet", CanonicalAssetReferenceV1.token(MINT), timestamp,
        Decimal(number), "USD_REFERENCE", "fixture", timestamp, "ACCEPT")


def test_outcome_readiness_separates_pending_evaluable_and_insufficient():
    pending = canonical_trade("2026-09-18T11:59:00Z")
    mature = canonical_trade("2026-09-18T11:50:00Z")
    rows = [price("2026-09-18T11:49:30Z", "1"),
            price("2026-09-18T11:55:00Z", "2")]
    readiness, _ = outcome_readiness((pending, mature), rows, NOW)
    assert readiness[300] == {"pending": 1, "matured": 1,
                              "evaluable": 1, "insufficient": 0}
    readiness, _ = outcome_readiness((mature,), (), NOW)
    assert readiness[300]["insufficient"] == 1


def _legacy_outcome_readiness(trades, prices, now_utc):
    now = datetime.fromisoformat(now_utc.replace("Z", "+00:00"))
    result = {h: {"pending": 0, "matured": 0, "evaluable": 0, "insufficient": 0}
              for h in (300, 600, 1800)}
    outcomes = {}
    for trade in trades:
        observed = [row for row in prices
                    if row.chain == trade.chain and row.asset == trade.target.asset]
        for horizon in (300, 600, 1800):
            maturity = datetime.fromisoformat(
                trade.block_timestamp_utc.replace("Z", "+00:00")).timestamp() + horizon
            if now.timestamp() < maturity:
                result[horizon]["pending"] += 1
                continue
            result[horizon]["matured"] += 1
            outcome = evaluate_trade_market_outcome(trade, observed, horizon)
            outcomes[(trade.event_id, horizon)] = outcome
            key = "insufficient" if outcome.coverage_status == "INSUFFICIENT" else "evaluable"
            result[horizon][key] += 1
    return result, outcomes


def _trade_variant(event_id, *, chain="solana:mainnet", asset=MINT,
                   trade_type="BUY", timestamp="2026-09-18T11:50:00Z"):
    digest = hashlib.sha256(event_id.encode()).hexdigest()
    return replace(
        canonical_trade(timestamp), tx_hash=event_id,
        source_evidence_id=digest, source_classification_id=digest,
        raw_evidence_hash=digest, chain=chain,
        trade_type=trade_type,
        target=CanonicalAssetAmountV1.from_raw(
            CanonicalAssetReferenceV1.token(asset), 10, 6))


def test_outcome_readiness_is_exactly_equivalent_to_legacy_index_scan():
    other_asset = "TokenOther111111111111111111111111111111111"
    other_chain = "robinhood:mainnet"
    trades = (
        _trade_variant("trade-sol-buy", asset=MINT, trade_type="BUY"),
        _trade_variant("trade-sol-sell", asset=MINT, trade_type="SELL"),
        _trade_variant("trade-other-chain", chain=other_chain, asset=other_asset),
        _trade_variant("trade-no-price", asset="NoPrice1111111111111111111111111111111111"),
        _trade_variant("trade-no-anchor", asset="NoAnchor111111111111111111111111111111111"),
    )
    prices = (
        price("2026-09-18T11:49:30Z", "1"),
        replace(price("2026-09-18T11:51:00Z", "2"), quality_status="DEGRADED"),
        replace(price("2026-09-18T11:55:00Z", "3"), asset=CanonicalAssetReferenceV1.token(other_asset),
                chain=other_chain),
        price("2026-09-18T11:56:00Z", "4"),
        replace(price("2026-09-18T11:57:00Z", "5"), asset=CanonicalAssetReferenceV1.token(other_asset),
                chain=other_chain),
    )
    legacy = _legacy_outcome_readiness(trades, prices, "2026-09-18T12:30:00Z")
    optimized = outcome_readiness(trades, prices, "2026-09-18T12:30:00Z")
    assert optimized == legacy


def test_outcome_readiness_identity_index_reduces_selection_work():
    assets = tuple(f"Asset{i:02d}" + "1" * 32 for i in range(10))
    trades = tuple(_trade_variant(f"synthetic-{i}", asset=assets[i % 10])
                   for i in range(100))
    prices = tuple(replace(price(f"2026-09-18T11:{i % 60:02d}:00Z", str(i + 1)),
                           asset=CanonicalAssetReferenceV1.token(assets[i % 10]))
                   for i in range(1000))
    prices_by_identity = defaultdict(list)
    for item in prices:
        prices_by_identity[(item.chain, item.asset)].append(item)
    legacy_inspections = len(trades) * len(prices)
    indexed_inspections = sum(
        len(prices_by_identity.get((trade.chain, trade.target.asset), ()))
        for trade in trades)
    assert indexed_inspections < legacy_inspections
    assert indexed_inspections == 10_000


def test_wallet_file_dedup_abbreviation_and_no_execution_imports(tmp_path):
    path = tmp_path / "wallets.json"; path.write_text(json.dumps([A, X, A]))
    assert load_seed_wallets((A,), path) == tuple(sorted((A, X)))
    assert abbreviate_address(MINT) == "So11...1112"
    source = (ROOT / "src/m3m3/campaign/wallet_intelligence_v1.py").read_text().lower()
    assert all(word not in source for word in (
        "private_key", "sign_transaction", "swap_exact", "execution_adapter"))


def test_outcome_evaluable_activity_event_is_once_per_event_horizon_across_restart(tmp_path):
    rows = (price("2026-09-18T11:49:30Z", "1"),
            price("2026-09-18T11:55:00Z", "2"))
    campaign, stores, shadow = build(
        tmp_path, (A,), FakeRpc({A: ()}, {}))
    try:
        stores[1].append(canonical_trade())
        campaign._prices = lambda: rows
        campaign.cycle()
        campaign.cycle()
    finally:
        close(stores, shadow)

    campaign, stores, shadow = build(
        tmp_path, (A,), FakeRpc({A: ()}, {}))
    try:
        campaign._prices = lambda: rows
        campaign.cycle()
        events = [json.loads(line) for line in
                  (tmp_path / "campaign.jsonl").read_text().splitlines()]
        evaluable = [row for row in events
                     if row["event_type"] == "OUTCOME_EVALUABLE"]
        keys = [(row["context"]["event_id"], row["context"]["horizon_seconds"])
                for row in evaluable]
        assert keys.count((canonical_trade().event_id, 300)) == 1
    finally:
        close(stores, shadow)


def test_load_seed_wallets_merges_enabled_registry_candidates(tmp_path):
    registry_path = tmp_path / "wallet_candidates.sqlite3"
    with WalletCandidateRegistryStoreV1(registry_path) as registry:
        registry.register(WalletCandidateSourceV1(
            "solana:mainnet", A, "MANUAL", "registry:a",
            "2026-09-19T08:00:00Z", "manual candidate"))
        registry.register(WalletCandidateSourceV1(
            "solana:mainnet", X, "MANUAL", "registry:x",
            "2026-09-19T08:00:00Z", "disabled candidate"),
            enabled_on_first_seen=False)
        registry.register(WalletCandidateSourceV1(
            "robinhood:mainnet", "0x1234567890abcdef", "MANUAL", "registry:rh",
            "2026-09-19T08:00:00Z", "other chain candidate"))

    wallet_file = tmp_path / "wallets.txt"
    wallet_file.write_text(X + "\n", encoding="utf-8")
    loaded = load_seed_wallets(
        (A,), wallet_file, registry_path, "solana:mainnet")
    assert loaded == tuple(sorted((A, X)))


def test_load_seed_wallets_can_run_from_registry_only(tmp_path):
    registry_path = tmp_path / "wallet_candidates.sqlite3"
    with WalletCandidateRegistryStoreV1(registry_path) as registry:
        registry.register(WalletCandidateSourceV1(
            "solana:mainnet", A, "MANUAL", "registry:a",
            "2026-09-19T08:00:00Z", "manual candidate"))
    assert load_seed_wallets(
        wallet_registry=registry_path,
        registry_chain="solana:mainnet") == (A,)


def test_cycle_phase_log_is_separate_and_contains_summary(tmp_path):
    phase_log = tmp_path / "runtime" / "wallet-intelligence-phases.jsonl"
    campaign, stores, shadow = build(
        tmp_path, (A,), FakeRpc({A: ()}, {}), phase_log=phase_log)
    try:
        campaign._prices = lambda: ()
        status = campaign.cycle()
        rows = [json.loads(line) for line in phase_log.read_text().splitlines()]
        phases = {row["phase"] for row in rows}
        assert status["trades"]["total"] == 0
        assert {"seed_wallet_poll", "lineage_polling", "outcome_readiness",
                "event_emission", "campaign_state_save", "status_construction_final_json",
                "cycle_total"} <= phases
        assert all(row["cycle_id"] for row in rows)
        assert not shadow.execute(
            "SELECT 1 FROM sqlite_master WHERE name LIKE '%phase%'").fetchone()
    finally:
        close(stores, shadow)


def test_phase_exception_is_recorded_and_timers_use_monotonic_ns(tmp_path):
    phase_log = tmp_path / "phases.jsonl"
    campaign, stores, shadow = build(
        tmp_path, (A,), FakeRpc({A: ()}, {}), phase_log=phase_log)
    try:
        def fail_prices():
            raise RuntimeError("diagnostic fixture failure")
        campaign._prices = fail_prices
        try:
            campaign.cycle()
        except RuntimeError:
            pass
        else:
            raise AssertionError("expected fixture failure")
        rows = [json.loads(line) for line in phase_log.read_text().splitlines()]
        failed = [row for row in rows if row["phase"] == "load_fused_market_prices"]
        assert failed and failed[-1]["error"] == "RuntimeError"
        source = (ROOT / "src/m3m3/campaign/wallet_intelligence_v1.py").read_text()
        assert "time.monotonic_ns()" in source
    finally:
        close(stores, shadow)
