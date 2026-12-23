"""V6.6.2 isolated live-shadow runtime and replay-capture tests."""
from __future__ import annotations

from dataclasses import asdict, replace
import hashlib
import json
from pathlib import Path
import sqlite3
import threading
from unittest.mock import patch

import pytest

from m3m3.campaign.wallet_rpc_replay_v1 import (
    _ReplayStores, _semantic_categories, run_replay,
)
from m3m3.campaign.wallet_rpc_shadow_v1 import (
    CapturingReadOnlyRpcV1, ShadowExecutionProhibitedError,
    WalletRpcShadowRuntimeV1, assert_read_only_provider,
    default_pipeline_config, load_shadow_cohort, validate_shadow_root,
)
from m3m3.events.solana_live_trade_v1 import SolanaTradeDetectionPolicyV1
from m3m3.events.solana_transaction_v1 import SolanaTokenDeltaV1
from m3m3.ingestion.solana.transaction_v1 import parse_get_transaction_response
from m3m3.ingestion.solana.wallet_activity_v1 import (
    SolanaActivityRpcError, SolanaSignatureInfoV1,
)
from m3m3.ingestion.solana.wallet_rpc_replay_v1 import (
    REPLAY_BUNDLE_SCHEMA, ReplayQuotePolicyV1, ReplayRpcProviderV1,
    load_replay_bundle,
)
from m3m3.storage.wallet_rpc_shadow_evidence_v1 import (
    ShadowEvidenceContradictionError, WalletRpcShadowEvidenceStoreV1,
)


ROOT = Path(__file__).resolve().parents[2]
FIXTURE = ROOT / "tests/fixtures/solana_transaction_v1/versioned_success.json"
NOW = "2026-10-11T12:00:00.000000Z"
A = "4vJ9JU1bJJE96FWSJKvHsmmFADCg4gpZQff4P3bkLKi"
B = "YMN9Qj5jPNp7j14VPcML1B6xGgcPWVZUGLFU3Mnyfaf"
ACCOUNT1 = "CktRuQ2mttgRGkXJtyksdKHjUdc2C4TgDzyB98oEzy8"
ACCOUNT2 = "SysvarRent111111111111111111111111111111111"
MINT = "So11111111111111111111111111111111111111112"
USDC = "US517G5965aydkZ46HS38QLi7UQiSojurfbQfKCELFx"


def b58(number, size=64):
    alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    raw = number.to_bytes(size, "big")
    value = int.from_bytes(raw, "big")
    encoded = ""
    while value:
        value, remainder = divmod(value, 58)
        encoded = alphabet[remainder] + encoded
    return "1" * (len(raw) - len(raw.lstrip(b"\0"))) + (encoded or "")


def info(number, *, slot=None):
    return SolanaSignatureInfoV1(
        b58(number), number if slot is None else slot, None, None,
        1_797_000_000 + number, "confirmed", None)


def _delta(index, account, mint, wallet, change):
    pre = 1000 if change >= 0 else 1000 - change
    post = pre + change
    return SolanaTokenDeltaV1(
        index, account, mint, wallet, wallet, pre, post, change, 6,
        "INCREASE" if change > 0 else "DECREASE", "PERSISTING",
        "CONSISTENT")


def evidence(number, *, wallet=A):
    base = parse_get_transaction_response(
        FIXTURE.read_bytes(), source_identifier=f"fixture:shadow:{number}")
    return replace(
        base, signature=b58(number), slot=number, block_time_utc=NOW,
        token_deltas=(
            _delta(1, ACCOUNT1, MINT, wallet, 50),
            _delta(2, ACCOUNT2, USDC, wallet, -40),
        ), outer_instructions=(), inner_instructions=())


class FakeRpc:
    def __init__(self, histories, evidence_by_signature=None):
        self.histories = {key: tuple(value) for key, value in histories.items()}
        self.evidence = evidence_by_signature or {}
        self.attempts = 0
        self.retries_performed = self.rate_limits = self.timeouts = 0

    def get_signatures_for_address(self, wallet, **config):
        self.attempts += 1
        rows = list(self.histories[wallet])
        before = config.get("before")
        if before is not None:
            match = [i for i, item in enumerate(rows) if item.signature == before]
            if not match:
                return ()
            rows = rows[match[0] + 1:]
        until = config.get("until")
        if until is not None:
            match = [i for i, item in enumerate(rows) if item.signature == until]
            if match:
                rows = rows[:match[0] + 1]
        return tuple(rows[:config["limit"]])

    def get_transaction(self, signature, **_config):
        self.attempts += 1
        return self.evidence[signature]


class ExclusiveUntilRpc(FakeRpc):
    """Match Solana providers that exclude the ``until`` signature."""

    def get_signatures_for_address(self, wallet, **config):
        rows = super().get_signatures_for_address(wallet, **config)
        until = config.get("until")
        return tuple(item for item in rows if item.signature != until)


def policies():
    return (
        SolanaTradeDetectionPolicyV1.create(
            spl_mints=(USDC,), require_wallet_signer=False),
        ReplayQuotePolicyV1((USDC,), False, False),
    )


def runtime(tmp_path, *, wallets=(A,), provider=None, bootstrap=1,
            config=None):
    live, replay = policies()
    if provider is None:
        provider = FakeRpc({A: (info(3), info(2))}, {b58(3): evidence(3)})
    # Root validation has dedicated tests below.  Other unit tests use an
    # external pytest temporary directory and exercise runtime behaviour only.
    with patch(
            "m3m3.campaign.wallet_rpc_shadow_v1.validate_shadow_root",
            side_effect=lambda value: Path(value).resolve()):
        return WalletRpcShadowRuntimeV1(
            shadow_root=tmp_path / "shadow", wallets=wallets,
            provider=provider, quote_policy=live, replay_quote_policy=replay,
            config=config or default_pipeline_config(),
            bootstrap_history=bootstrap, now=lambda: NOW)


@pytest.mark.parametrize("version", ("v6_6_2", "v6_6_3", "v6_6_4"))
def test_versioned_repository_shadow_roots_are_allowed(
        tmp_path, monkeypatch, version):
    repository = tmp_path / "repository"
    monkeypatch.setattr(
        "m3m3.campaign.wallet_rpc_shadow_v1._repo_root",
        lambda: repository)
    candidate = repository / "data" / "shadow" / version / "run"
    assert validate_shadow_root(candidate) == candidate.resolve()


@pytest.mark.parametrize("relative", (
    "data/shadow/v6_6_5/run",
    "data/shadow/foo/run",
    "data/other/run",
    "data/shadow/v6_6_4/../../../escape",
    "data/shadow/v6_6_4/../v6_6_5/traversal",
))
def test_non_allowlisted_repository_roots_are_rejected(
        tmp_path, monkeypatch, relative):
    repository = tmp_path / "repository"
    monkeypatch.setattr(
        "m3m3.campaign.wallet_rpc_shadow_v1._repo_root",
        lambda: repository)
    with pytest.raises(ValueError, match="restricted"):
        validate_shadow_root(repository / relative)


def test_external_absolute_shadow_root_is_rejected(tmp_path, monkeypatch):
    repository = tmp_path / "repository"
    monkeypatch.setattr(
        "m3m3.campaign.wallet_rpc_shadow_v1._repo_root",
        lambda: repository)
    with pytest.raises(ValueError, match="restricted"):
        validate_shadow_root(tmp_path / "external-shadow")


def test_shadow_state_paths_remain_inside_v6_6_4_root(
        tmp_path, monkeypatch):
    repository = tmp_path / "repository"
    monkeypatch.setattr(
        "m3m3.campaign.wallet_rpc_shadow_v1._repo_root",
        lambda: repository)
    root = repository / "data" / "shadow" / "v6_6_4" / "run"
    live, replay = policies()
    with WalletRpcShadowRuntimeV1(
            shadow_root=root, wallets=(A,), provider=FakeRpc({A: ()}),
            quote_policy=live, replay_quote_policy=replay,
            config=default_pipeline_config(), bootstrap_history=0,
            now=lambda: NOW) as subject:
        assert subject.paths.root == root.resolve()
        assert all(path.is_relative_to(subject.paths.root)
                   for path in subject.paths.database_paths())


@pytest.mark.parametrize("relative", (
    "data/prospective", "data/runtime", "data/db_backups", "data/replay"))
def test_product_paths_are_rejected(relative):
    with pytest.raises(ValueError, match="productive|restricted"):
        validate_shadow_root(ROOT / relative)


def test_execution_is_explicitly_disabled(tmp_path):
    with runtime(tmp_path) as subject:
        assert subject.mode == "SHADOW"
        assert subject.execution_enabled is False


def test_provider_with_signer_or_submit_surface_is_rejected():
    class Unsafe(FakeRpc):
        signer = object()

        def submit_transaction(self):
            raise AssertionError("must never be called")

    with pytest.raises(ShadowExecutionProhibitedError):
        assert_read_only_provider(Unsafe({A: ()}))


def test_provider_safety_check_never_evaluates_secret_property():
    class SecretDescriptor(FakeRpc):
        @property
        def private_key(self):
            raise AssertionError("secret property must not be evaluated")

    with pytest.raises(ShadowExecutionProhibitedError):
        assert_read_only_provider(SecretDescriptor({A: ()}))


def test_execution_tripwire_blocks_future_dynamic_calls(tmp_path):
    with WalletRpcShadowEvidenceStoreV1(
            tmp_path / "archive.sqlite3", wallets=(A,)) as archive:
        rpc = CapturingReadOnlyRpcV1(FakeRpc({A: ()}), archive)
        with pytest.raises(ShadowExecutionProhibitedError):
            rpc.swap(A)
        with pytest.raises(ShadowExecutionProhibitedError):
            rpc.submit_transaction(b"payload")
        with pytest.raises(ShadowExecutionProhibitedError):
            rpc.send_raw_transaction(b"payload")


def test_fake_provider_discovery_hydration_and_capture(tmp_path):
    with runtime(tmp_path) as subject:
        snapshot = subject.cycle()
        assert snapshot["signatures_discovered"] == 1
        assert snapshot["signatures_hydrated"] == 1
        assert snapshot["evidence"]["evidence_captured"] == 1
        assert snapshot["rpc"]["signature_calls"] >= 2
        assert snapshot["rpc"]["transaction_calls"] == 1


def test_finality_promotion_does_not_block_discovery_before_hydration(tmp_path):
    class PromotingRpc(FakeRpc):
        def __init__(self):
            super().__init__(
                {A: (info(3), info(2))}, {b58(3): evidence(3)})
            self.signature_reads = 0

        def get_signatures_for_address(self, wallet, **config):
            rows = super().get_signatures_for_address(wallet, **config)
            self.signature_reads += 1
            if self.signature_reads > 1:
                return tuple(replace(
                    item, confirmation_status="finalized") for item in rows)
            return rows

    with runtime(tmp_path, provider=PromotingRpc()) as subject:
        snapshot = subject.cycle()
        assert snapshot["runtime_status"] == "IDLE"
        assert snapshot["signatures_hydrated"] == 1
        assert snapshot["obligations"]["done"] == 2


def test_duplicate_provider_page_and_evidence_are_idempotent(tmp_path):
    with WalletRpcShadowEvidenceStoreV1(
            tmp_path / "archive.sqlite3", wallets=(A,)) as archive:
        rows = (info(3), info(2))
        request = {"limit": 2, "commitment": "confirmed"}
        first = archive.capture_signature_page(A, rows, request=request)
        second = archive.capture_signature_page(A, rows, request=request)
        archive.capture_transaction(evidence(3))
        archive.capture_transaction(evidence(3))
        assert first == second
        assert archive.stats()["pages"] == 1
        assert archive.stats()["evidence_captured"] == 1


def test_rehydration_reads_durable_evidence_without_provider_refetch(tmp_path):
    class MustNotRefetch(FakeRpc):
        def get_transaction(self, signature, **_config):
            raise AssertionError("durable transaction evidence must be reused")

    with WalletRpcShadowEvidenceStoreV1(
            tmp_path / "archive.sqlite3", wallets=(A,)) as archive:
        archive.capture_signature_page(A, (info(3),), request={"limit": 1})
        original = evidence(3)
        archive.capture_transaction(original)
        rpc = CapturingReadOnlyRpcV1(MustNotRefetch({A: (info(3),)}), archive)

        assert rpc.get_transaction(b58(3)) == original
        assert rpc.metrics()["evidence_cache_hits"] == 1


def test_contradictory_signature_fact_is_rejected_atomically(tmp_path):
    with WalletRpcShadowEvidenceStoreV1(
            tmp_path / "archive.sqlite3", wallets=(A,)) as archive:
        archive.capture_signature_page(
            A, (info(3),), request={"limit": 1})
        with pytest.raises(ShadowEvidenceContradictionError, match="contradictory"):
            archive.capture_signature_page(
                A, (info(3, slot=99),), request={"limit": 1})
        assert archive.stats()["signatures"] == 1


def test_confirmation_promotion_is_canonical_equivalent_evidence(tmp_path):
    with WalletRpcShadowEvidenceStoreV1(
            tmp_path / "archive.sqlite3", wallets=(A,)) as archive:
        confirmed = info(3)
        finalized = replace(confirmed, confirmation_status="finalized")
        archive.capture_signature_page(
            A, (confirmed,), request={"limit": 1, "commitment": "confirmed"})
        archive.capture_signature_page(
            A, (finalized,), request={"limit": 1, "commitment": "confirmed"})
        assert archive.stats()["signatures"] == 1
        assert archive.stats()["pages"] == 2
        bundle = archive.export_replay_bundle(
            tmp_path / "bundle.json",
            quote_policy=ReplayQuotePolicyV1((USDC,), False, False))
        assert bundle.wallets[0].signatures[0].confirmation_status == "confirmed"


def test_true_signature_contradiction_has_structured_diagnostics(tmp_path):
    with WalletRpcShadowEvidenceStoreV1(
            tmp_path / "archive.sqlite3", wallets=(A,)) as archive:
        archive.capture_signature_page(A, (info(3),), request={"limit": 1})
        with pytest.raises(ShadowEvidenceContradictionError) as raised:
            archive.capture_signature_page(
                A, (info(3, slot=99),), request={"limit": 1})
        detail = raised.value.diagnostic()
        assert detail["identity_key"].endswith(b58(3))
        assert detail["differing_fields"] == ["slot"]
        assert len(detail["old_digest"]) == len(detail["new_digest"]) == 64


def test_replay_export_excludes_history_older_than_seed_boundary(tmp_path):
    with WalletRpcShadowEvidenceStoreV1(
            tmp_path / "archive.sqlite3", wallets=(A,)) as archive:
        newer = replace(info(3), transaction_index=30)
        boundary = replace(info(2), transaction_index=20)
        older_same_slot = replace(info(4, slot=2), transaction_index=10)
        older_slot = info(1)
        archive.capture_signature_page(
            A, (newer, boundary, older_same_slot, older_slot),
            request={"limit": 4})
        archive.record_boundary(A, boundary)
        bundle = archive.export_replay_bundle(
            tmp_path / "bundle.json",
            quote_policy=ReplayQuotePolicyV1((USDC,), False, False))
        assert [item.signature for item in bundle.wallets[0].signatures] == [
            newer.signature]
        assert archive.stats()["evidence_missing"] == 1


def test_snapshot_amplification_is_measured(tmp_path):
    with runtime(tmp_path) as subject:
        subject.cycle()
        subject.cycle()
        stats = subject.archive.stats()
        assert stats["snapshot_payload_bytes"] > 0
        assert stats["snapshot_latest_payload_bytes"] > 0
        assert stats["snapshot_amplification_ratio"] >= 1.0
        assert stats["snapshot_full_checkpoints"] == 1
        assert stats["snapshot_logical_bytes"] >= stats["snapshot_physical_bytes"]
        assert {"snapshot_deltas", "snapshot_dedup_saved_bytes",
                "average_delta_bytes", "max_delta_chain_length",
                "reconstruct_ms", "verify_ms"} <= set(stats)
        logical = subject.archive.load_latest_snapshot()
        scheduler = logical["wallet_rpc_scheduler_state_v1"]
        admission = [row for row in scheduler if row["scheduler_key"].startswith(
            "wallet-rpc-admission-v1:")]
        assert admission
        assert json.loads(admission[0]["last_stream_id"])[
            "schema_version"] == "m3m3-wallet-rpc-admission/v1"


def test_contradictory_normalized_evidence_is_rejected(tmp_path):
    with WalletRpcShadowEvidenceStoreV1(
            tmp_path / "archive.sqlite3", wallets=(A,)) as archive:
        archive.capture_signature_page(A, (info(3),), request={"limit": 1})
        archive.capture_transaction(evidence(3))
        with pytest.raises(ShadowEvidenceContradictionError, match="contradictory"):
            archive.capture_transaction(replace(
                evidence(3), source_identifier="different-source"))


def test_true_transaction_result_mutation_remains_fail_closed(tmp_path):
    with WalletRpcShadowEvidenceStoreV1(
            tmp_path / "archive.sqlite3", wallets=(A,)) as archive:
        archive.capture_signature_page(A, (info(3),), request={"limit": 1})
        original = evidence(3)
        archive.capture_transaction(original)
        with pytest.raises(ShadowEvidenceContradictionError) as raised:
            archive.capture_transaction(replace(
                original,
                block_time_utc="2026-10-11T12:00:01.000000Z"))
        assert raised.value.differing_fields == ("block_time_utc",)


def test_restart_reuses_durable_state_without_duplicate_activity(tmp_path):
    provider = FakeRpc({A: (info(3), info(2))}, {b58(3): evidence(3)})
    with runtime(tmp_path, provider=provider) as first:
        first.cycle()
        assert first.stores.activity.count_observations(
            chain="solana:mainnet", wallet_address=A) == 1
    with runtime(tmp_path, provider=provider) as restarted:
        snapshot = restarted.cycle()
        assert restarted.stores.activity.count_observations(
            chain="solana:mainnet", wallet_address=A) == 1
        assert snapshot["evidence"]["evidence_captured"] == 1
    events = [json.loads(line) for line in (
        tmp_path / "shadow/reports/activity.jsonl").read_text().splitlines()]
    assert "RECOVERED_AFTER_RESTART" in {item["event_type"] for item in events}


def test_captured_seed_boundary_promotes_exclusive_until_generation(tmp_path):
    provider = ExclusiveUntilRpc(
        {A: (info(3), info(2))}, {b58(3): evidence(3)})
    with runtime(tmp_path, provider=provider) as subject:
        first = subject.cycle()
        generation = subject.stores.work.list_generations()[0]
        assert generation.state == "SEALED"
        assert generation.boundary_proof_confidence == "VERIFIED"
        assert first["boundary_confidence"] == {"VERIFIED": 1}
        subject.cycle()
        generation = subject.stores.work.list_generations()[0]
        cursor = subject.stores.activity.get_cursor(
            chain="solana:mainnet", wallet_address=A,
            commitment="confirmed")
        assert generation.state == "COMMITTED"
        assert cursor.newest_seen_signature == b58(3)


def test_shadow_authority_and_cursor_never_leave_shadow_root(tmp_path):
    with runtime(tmp_path) as subject:
        subject.cycle()
        assert subject.guard.state_path.is_relative_to(subject.paths.root)
        cursor = subject.stores.activity.get_cursor(
            chain="solana:mainnet", wallet_address=A,
            commitment="confirmed")
        assert cursor.newest_seen_signature == b58(3)
        assert not (ROOT / "data/prospective/campaign_state.json.writer.lock").exists()


def test_telemetry_snapshot_contains_dashboard_contract(tmp_path):
    with runtime(tmp_path) as subject:
        value = subject.cycle()
        assert value["schema_version"] == "m3m3-wallet-rpc-shadow-telemetry/v1"
        assert value["mode"] == "SHADOW"
        assert value["execution_enabled"] is False
        assert value["runtime_status"] == "IDLE"
        assert set(value["obligations"]) == {
            "pending", "retry_wait", "done", "blocked"}
        assert {"logical_calls", "rate_limits", "timeouts", "retries"} <= set(
            value["rpc"])
        assert value["wallets_paused"] == 0
        assert value["wallets_throttled"] == 0
        assert value["max_wallet_pressure"] >= 0
        admission = value["admission"]
        assert admission["per_wallet"][A]["schema_version"] == \
            "m3m3-wallet-rpc-admission/v1"
        assert {
            "admitted_pending", "hydration_pending", "processing_pending",
            "signatures_pending", "oldest_pending_age_seconds",
            "arrival_rate", "completion_rate", "pause_count",
            "throttle_count", "seconds_paused", "discovery_page_depth",
        } <= set(admission["per_wallet"][A])
        assert value["database_sizes_bytes"]["archive.sqlite3"] > 0
        persisted = json.loads(subject.paths.telemetry.read_text())
        assert persisted == value


def test_run_loop_stops_cleanly_after_bounded_cycle(tmp_path):
    with runtime(tmp_path) as subject:
        value = subject.run(interval_seconds=0, max_cycles=1)
        assert value["runtime_status"] == "STOPPED"
        assert value["discovery_cycles"] == 1


def test_pre_requested_graceful_shutdown_performs_no_cycle(tmp_path):
    event = threading.Event()
    event.set()
    with runtime(tmp_path) as subject:
        value = subject.run(interval_seconds=1, stop_event=event)
        assert value["runtime_status"] == "STOPPED"
        assert value["discovery_cycles"] == 0


def test_replay_bundle_export_contains_full_transaction_evidence(tmp_path):
    with runtime(tmp_path) as subject:
        subject.cycle()
        bundle = subject.export_replay()
        loaded = load_replay_bundle(subject.paths.replay_bundle)
        assert loaded == bundle
        assert bundle.warnings == ()
        assert bundle.wallets[0].boundary.signature == b58(2)
        assert bundle.wallets[0].signatures[0].evidence == evidence(3)


def test_replay_bundle_output_cannot_escape_shadow_root(tmp_path):
    with runtime(tmp_path) as subject:
        subject.cycle()
        with pytest.raises(ValueError, match="inside the shadow root"):
            subject.export_replay(tmp_path / "outside.json")


def test_live_shadow_to_offline_replay_roundtrip_is_complete(tmp_path):
    with runtime(tmp_path) as subject:
        # Drive the live side to the same derived-work fixed point that the
        # replay harness intentionally reaches before reporting COMPLETE.
        for _ in range(8):
            shadow = subject.cycle()
        bundle = subject.export_replay()
        shadow_categories = _semantic_categories(subject.stores)
    report = run_replay(bundle, tmp_path / "offline-replay")
    replay_stores = _ReplayStores.open(tmp_path / "offline-replay")
    try:
        replay_categories = _semantic_categories(replay_stores)
    finally:
        replay_stores.close()
    assert report["status"] == "COMPLETE"
    assert report["missing_input"] == []
    assert report["signatures"]["hydrated"] == shadow["signatures_hydrated"]
    assert replay_categories == shadow_categories


def test_v2_replays_exact_durable_pages_and_original_observation_time(tmp_path):
    histories = {A: tuple(info(number) for number in range(6, 1, -1))}
    evidence_by_signature = {
        b58(number): replace(evidence(number), token_deltas=())
        for number in range(3, 7)
    }
    provider = FakeRpc(histories, evidence_by_signature)
    config = default_pipeline_config(
        discovery_pages=1, discovery_page_limit=2, signature_budget=2,
        hydration_budget=2, per_wallet_budget=2, processing_budget=2)
    with runtime(
            tmp_path, provider=provider, bootstrap=4,
            config=config) as subject:
        for _ in range(8):
            subject.cycle()
        bundle = subject.archive.export_replay_bundle(
            subject.paths.replay_bundle,
            quote_policy=subject.replay_quote_policy,
            replay_time_utc="2026-10-12T12:00:00.000000Z",
            work_store=subject.stores.work,
            activity_store=subject.stores.activity)
        shadow_categories = _semantic_categories(subject.stores)

    assert bundle.schema_version == REPLAY_BUNDLE_SCHEMA
    assert bundle.chronology is not None
    state = bundle.chronology.state
    source_generations = state["wallet_rpc_generation_v1"]
    assert len(source_generations) == 1
    source_generation = source_generations[0]
    source_pages = sorted(
        state["wallet_rpc_discovery_page_v1"],
        key=lambda row: row["page_ordinal"])
    assert [row["page_ordinal"] for row in source_pages] == [0, 1, 2]
    assert [[item["signature"] for item in row["response_items"]]
            for row in source_pages] == [
                [b58(6), b58(5)], [b58(4), b58(3)], [b58(2)]]
    assert source_generation["generation_id"] == source_pages[0][
        "generation_id"]
    assert source_generation["boundary_proof_confidence"] == "VERIFIED"
    assert {row["observed_at_utc"] for row in state[
        "wallet_rpc_activity_observation_time_v1"]} == {NOW}
    assert sum(event.kind == "WORK_SNAPSHOT_CAPTURED"
               for event in bundle.chronology.events) >= 3

    report = run_replay(bundle, tmp_path / "v2-page-aware-replay")
    replay_stores = _ReplayStores.open(tmp_path / "v2-page-aware-replay")
    try:
        replay_categories = _semantic_categories(replay_stores)
        replay_generation = replay_stores.work.get_generation(
            source_generation["generation_id"])
        replay_pages = replay_stores.work.list_discovery_pages(
            source_generation["generation_id"])
        replay_observation_times = {
            row[0] for row in replay_stores.activity._connection.execute(
                "SELECT observed_at_utc FROM wallet_activity_observation")}
    finally:
        replay_stores.close()
    assert report["status"] == "COMPLETE"
    assert replay_generation.generation_id == source_generation["generation_id"]
    assert [asdict(item) for item in replay_pages] == [{
        key: value for key, value in row.items()
        if key not in {"schema_version", "response_items"}
    } for row in source_pages]
    assert replay_categories == shadow_categories
    assert replay_observation_times == {NOW}


def test_v2_multi_wallet_provider_assumed_authority_never_advances(tmp_path):
    provider = FakeRpc({A: (), B: ()})
    with runtime(
            tmp_path, wallets=(A, B), provider=provider,
            bootstrap=0) as subject:
        subject.cycle()
        provider.histories[A] = (info(3),)
        provider.histories[B] = (info(13),)
        provider.evidence.update({
            b58(3): replace(evidence(3, wallet=A), token_deltas=(
                _delta(1, ACCOUNT1, MINT, A, 50),)),
            b58(13): replace(evidence(13, wallet=B), token_deltas=(
                _delta(1, ACCOUNT1, MINT, B, 50),)),
        })
        for _ in range(7):
            subject.cycle()
        bundle = subject.export_replay()
        shadow_categories = _semantic_categories(subject.stores)
        source_generations = subject.stores.work.list_generations()
        source_seed_streams = subject.stores.work.list_streams(purpose="SEED")
        source_cursors = subject.stores.activity._connection.execute(
            "SELECT wallet_address,newest_seen_signature "
            "FROM wallet_activity_cursor ORDER BY wallet_address").fetchall()

    assert len(source_generations) == 2
    assert {(item.state, item.boundary_proof_confidence)
            for item in source_generations} == {("SEALED", "PROVIDER_ASSUMED")}
    assert all(item.processed_high_signature is None
               for item in source_seed_streams)
    assert source_cursors == []

    report = run_replay(bundle, tmp_path / "provider-assumed-replay")
    replay_stores = _ReplayStores.open(tmp_path / "provider-assumed-replay")
    try:
        replay_categories = _semantic_categories(replay_stores)
        replay_generations = replay_stores.work.list_generations()
        replay_seed_streams = replay_stores.work.list_streams(purpose="SEED")
        replay_cursors = replay_stores.activity._connection.execute(
            "SELECT wallet_address,newest_seen_signature "
            "FROM wallet_activity_cursor ORDER BY wallet_address").fetchall()
    finally:
        replay_stores.close()
    assert report["status"] == "COMPLETE"
    assert {(item.generation_id, item.state, item.boundary_proof_confidence)
            for item in replay_generations} == {
                (item.generation_id, "SEALED", "PROVIDER_ASSUMED")
                for item in source_generations}
    assert all(item.processed_high_signature is None
               for item in replay_seed_streams)
    assert replay_cursors == []
    assert replay_categories == shadow_categories


def test_replay_provider_preserves_captured_source_identifier(tmp_path):
    with runtime(tmp_path) as subject:
        subject.cycle()
        bundle = subject.export_replay()
    replayed = ReplayRpcProviderV1(bundle).get_transaction(b58(3))
    assert replayed.source_identifier == "fixture:shadow:3"


@pytest.mark.parametrize("failure,metric", (
    (SolanaActivityRpcError("RPC HTTP 429 rate limit"), "rate_limits"),
    (TimeoutError("timeout"), "timeouts"),
))
def test_rpc_429_and_timeout_are_counted_and_archived(
        tmp_path, failure, metric):
    class Failing(FakeRpc):
        def get_transaction(self, signature, **_config):
            raise failure

    with WalletRpcShadowEvidenceStoreV1(
            tmp_path / f"{metric}.sqlite3", wallets=(A,)) as archive:
        archive.capture_signature_page(A, (info(3),), request={"limit": 1})
        rpc = CapturingReadOnlyRpcV1(Failing({A: (info(3),)}), archive)
        with pytest.raises(type(failure)):
            rpc.get_transaction(b58(3), commitment="confirmed")
        assert rpc.metrics()[metric] == 1
        assert archive.stats()["hydration_failures"] == 1


def test_malformed_hydration_is_not_archived_as_evidence(tmp_path):
    class Malformed(FakeRpc):
        def get_transaction(self, signature, **_config):
            return {"malformed": True}

    with WalletRpcShadowEvidenceStoreV1(
            tmp_path / "malformed.sqlite3", wallets=(A,)) as archive:
        archive.capture_signature_page(A, (info(3),), request={"limit": 1})
        rpc = CapturingReadOnlyRpcV1(Malformed({A: (info(3),)}), archive)
        assert rpc.get_transaction(b58(3)) == {"malformed": True}
        assert archive.stats()["evidence_captured"] == 0
        assert archive.stats()["hydration_failures"] == 1


def test_empty_head_is_safe_and_exportable(tmp_path):
    provider = FakeRpc({A: ()})
    with runtime(tmp_path, provider=provider) as subject:
        snapshot = subject.cycle()
        bundle = subject.export_replay()
        assert snapshot["signatures_discovered"] == 0
        assert snapshot["evidence"]["evidence_missing"] == 0
        assert bundle.wallets[0].signatures == ()


def test_multi_wallet_state_and_evidence_are_scoped(tmp_path):
    provider = FakeRpc(
        {A: (info(3), info(2)), B: (info(13), info(12))},
        {b58(3): evidence(3, wallet=A), b58(13): evidence(13, wallet=B)})
    with runtime(tmp_path, wallets=(A, B), provider=provider) as subject:
        snapshot = subject.cycle()
        bundle = subject.export_replay()
        assert snapshot["wallets_watched"] == 2
        assert snapshot["signatures_discovered"] == 2
        assert {item.wallet_address for item in bundle.wallets} == {A, B}
        assert all(len(item.signatures) == 1 for item in bundle.wallets)


def test_registry_cohort_is_read_only_and_bounded(tmp_path):
    registry = tmp_path / "registry.sqlite3"
    connection = sqlite3.connect(registry)
    connection.execute("""
        CREATE TABLE wallet_candidate(
            chain TEXT,wallet_address TEXT,enabled INTEGER)
    """)
    connection.executemany(
        "INSERT INTO wallet_candidate VALUES('solana:mainnet',?,1)",
        ((A,), (B,)))
    connection.commit(); connection.close()
    before = hashlib.sha256(registry.read_bytes()).hexdigest()
    cohort = load_shadow_cohort(
        wallet_registry=registry, wallet_limit=2)
    after = hashlib.sha256(registry.read_bytes()).hexdigest()
    assert cohort == tuple(sorted((A, B)))
    assert before == after
