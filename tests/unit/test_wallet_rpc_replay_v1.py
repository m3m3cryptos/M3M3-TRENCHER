"""Offline, deterministic Wallet RPC replay harness tests (V6.6.1)."""
from __future__ import annotations

from copy import deepcopy
from dataclasses import replace
import hashlib
import json
from pathlib import Path
import sqlite3
from types import SimpleNamespace

import pytest

from m3m3.campaign.wallet_rpc_replay_v1 import (
    RESTART_POINTS, ReplayBudgetsV1, _ReplayStores, _digest,
    _human_summary, _required_discovery_stream_ids, _semantic_categories,
    _semantic_chronology_order, _semantic_streams,
    export_activity_history_bundle, run_replay,
    validate_replay_output_directory, validate_replay_report,
)
from m3m3.events.canonical_trade_v1 import (
    CanonicalAssetAmountV1, CanonicalAssetReferenceV1,
    CanonicalWalletTradeV1,
)
from m3m3.events.live_downstream_lineage_v1 import (
    LiveLineageWalletWatchV1, LiveTokenLineageWatchV1,
)
from m3m3.events.solana_transaction_v1 import SolanaTokenDeltaV1
from m3m3.events.solana_wallet_activity_v1 import (
    SolanaWalletActivityCursorV1, SolanaWalletActivityObservationV1,
)
from m3m3.ingestion.solana.transaction_v1 import (
    parse_get_transaction_response,
)
from m3m3.ingestion.solana.wallet_rpc_replay_v1 import (
    REPLAY_BUNDLE_SCHEMA_V1,
    ReplayBoundaryV1, ReplayLineageScopeV1, ReplayQuotePolicyV1,
    ReplayRpcProviderV1, ReplaySignatureV1, ReplaySourceV1,
    ReplayWalletHistoryV1, WalletRpcReplayBundleV1, load_replay_bundle,
    write_replay_bundle,
)
from m3m3.storage.solana_wallet_activity_v1 import (
    SolanaWalletActivityStoreV1,
)


ROOT = Path(__file__).resolve().parents[2]
FIXTURE = ROOT / "tests/fixtures/solana_transaction_v1/versioned_success.json"
NOW = "2026-09-23T12:00:00.000000Z"
LATER = "2026-10-23T12:00:00.000000Z"
A = "4vJ9JU1bJJE96FWSJKvHsmmFADCg4gpZQff4P3bkLKi"
B = "YMN9Qj5jPNp7j14VPcML1B6xGgcPWVZUGLFU3Mnyfaf"
ACCOUNT1 = "CktRuQ2mttgRGkXJtyksdKHjUdc2C4TgDzyB98oEzy8"
ACCOUNT2 = "SysvarRent111111111111111111111111111111111"
MINT = "So11111111111111111111111111111111111111112"
USDC = "US517G5965aydkZ46HS38QLi7UQiSojurfbQfKCELFx"
TARGET = CanonicalAssetReferenceV1.token(MINT)


def b58(number, size=64):
    alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    raw = number.to_bytes(size, "big")
    value = int.from_bytes(raw, "big")
    encoded = ""
    while value:
        value, remainder = divmod(value, 58)
        encoded = alphabet[remainder] + encoded
    return "1" * (len(raw) - len(raw.lstrip(b"\0"))) + (encoded or "")


def _delta(index, account, mint, wallet, change):
    pre = 1000 if change >= 0 else 1000 - change
    post = pre + change
    return SolanaTokenDeltaV1(
        index, account, mint, wallet, wallet, pre, post, change, 6,
        "INCREASE" if change > 0 else "DECREASE", "PERSISTING",
        "CONSISTENT")


def evidence(number, *, wallet=A, target=50, quote=-40):
    base = parse_get_transaction_response(
        FIXTURE.read_bytes(), source_identifier=f"fixture:replay:{number}")
    return replace(
        base, signature=b58(number), slot=number, block_time_utc=NOW,
        token_deltas=(
            _delta(1, ACCOUNT1, MINT, wallet, target),
            _delta(2, ACCOUNT2, USDC, wallet, quote),
        ), outer_instructions=(), inner_instructions=())


def shared_evidence(number):
    base = evidence(number)
    return replace(base, token_deltas=(
        *base.token_deltas,
        _delta(3, A, MINT, B, 25),
        _delta(4, B, USDC, B, -20),
    ))


def history(wallet, numbers, *, with_evidence=True, boundary_number=1):
    return ReplayWalletHistoryV1(
        wallet,
        ReplayBoundaryV1(
            b58(boundary_number), boundary_number, 1_795_000_000, None,
            "EXPLICIT_SIGNATURE_BOUNDARY", "VERIFIED"),
        tuple(ReplaySignatureV1(
            b58(number), position, number, 1_795_000_000 + number, None,
            None, None, "confirmed",
            evidence(number, wallet=wallet) if with_evidence else None,
            None if with_evidence else "UNAVAILABLE")
            for position, number in enumerate(numbers)),
    )


def lineage_scope(lineage_id, wallet=A, *, slot=1, root_number=100):
    marker = f"{root_number:064x}"
    root_trade = CanonicalWalletTradeV1(
        "solana:mainnet", b58(root_number), wallet, NOW, "BUY",
        CanonicalAssetAmountV1.from_raw(TARGET, 1000, 6),
        CanonicalAssetAmountV1.from_raw(
            CanonicalAssetReferenceV1.token(USDC), 20, 6),
        marker, marker, "fixture:replay-lineage-root", marker)
    lineage = LiveTokenLineageWatchV1(
        lineage_id, "solana:mainnet", root_trade.event_id, wallet,
        TARGET, 1000, 6, NOW, "ACTIVE", NOW, LATER,
        4, 20, 1, 0)
    member = LiveLineageWalletWatchV1(
        lineage_id, "solana:mainnet", wallet, TARGET, 0, None, None,
        slot, NOW)
    return ReplayLineageScopeV1(lineage, (member,), root_trade)


def bundle(*histories, lineage_scopes=(), warnings=()):
    return WalletRpcReplayBundleV1.create(
        commitment="confirmed", replay_time_utc=NOW,
        quote_policy=ReplayQuotePolicyV1((USDC,), False, False),
        wallets=tuple(sorted(histories, key=lambda item: item.wallet_address)),
        lineage_scopes=tuple(sorted(
            lineage_scopes, key=lambda item: item.lineage.lineage_id)),
        source=ReplaySourceV1(
            "TEST_FIXTURE", "wallet-rpc-replay-tests", None,
            "canonical normalized evidence"),
        warnings=warnings)


def semantic(report):
    return report["semantic_digest"], report["category_digests"]


def watermark(report, purpose, scope_key=""):
    return next(item for item in report["watermarks"] if (
        item["purpose"], item["scope_key"]) == (purpose, scope_key))


def categories(output):
    stores = _ReplayStores.open(output)
    try:
        return _semantic_categories(stores)
    finally:
        stores.close()


def category_and_semantic_digest(values):
    category_digests = {
        name: _digest(value) for name, value in sorted(values.items())}
    return category_digests["cursors_watermarks"], _digest(category_digests)


def test_durable_chronology_uses_history_position_before_obligation_identity():
    state = {
        "wallet_rpc_discovery_stream_v1": [
            {"stream_id": "stream", "purpose": "SEED"}],
        "wallet_rpc_generation_v1": [{
            "generation_id": "generation", "stream_id": "stream",
            "generation_number": 3,
        }],
        "wallet_rpc_signature_v1": [{
            "chain": "solana:mainnet", "commitment": "confirmed",
            "signature": signature, "slot": slot,
            "transaction_index": transaction_index,
        } for signature, slot, transaction_index in (
            ("old-signature", 100, 5), ("new-signature", 101, 6))],
        "wallet_rpc_obligation_v1": [],
    }
    for obligation_id, signature_value, history_position in (
            ("z-old-obligation", "old-signature", 1),
            ("a-new-obligation", "new-signature", 0)):
        state["wallet_rpc_obligation_v1"].append({
            "obligation_id": obligation_id,
            "generation_id": "generation", "stream_id": "stream",
            "chain": "solana:mainnet", "commitment": "confirmed",
            "signature": signature_value, "wallet_address": A,
            "kind": "SEED_TRADE", "scope_key": A,
            "history_position": history_position, "state": "DONE",
            "completed_at_utc": NOW, "discovered_at_utc": NOW,
        })
    subject = SimpleNamespace(chronology=SimpleNamespace(state=state))

    order = _semantic_chronology_order(subject)

    assert order["z-old-obligation"] < order["a-new-obligation"]
    assert order["z-old-obligation"][-1] == "z-old-obligation"
    assert order["a-new-obligation"][-1] == "a-new-obligation"


def test_durable_chronology_uses_transaction_position_before_purpose():
    seed_stream = "seed-stream"
    lineage_stream = "lineage-stream"
    old_signature = "old-signature"
    new_signature = "new-signature"
    state = {
        "wallet_rpc_discovery_stream_v1": [
            {"stream_id": seed_stream, "purpose": "SEED"},
            {"stream_id": lineage_stream, "purpose": "LINEAGE_LIVE"},
        ],
        "wallet_rpc_generation_v1": [
            {"generation_id": "seed-generation", "stream_id": seed_stream,
             "generation_number": 13},
            {"generation_id": "lineage-generation",
             "stream_id": lineage_stream, "generation_number": 1},
        ],
        "wallet_rpc_signature_v1": [
            {"chain": "solana:mainnet", "commitment": "confirmed",
             "signature": old_signature, "slot": 456526241,
             "transaction_index": 278},
            {"chain": "solana:mainnet", "commitment": "confirmed",
             "signature": new_signature, "slot": 456526377,
             "transaction_index": 62},
        ],
        "wallet_rpc_obligation_v1": [
            {"obligation_id": "seed-old", "generation_id": "seed-generation",
             "stream_id": seed_stream, "chain": "solana:mainnet",
             "commitment": "confirmed", "signature": old_signature,
             "wallet_address": A, "kind": "SEED_TRADE", "scope_key": A,
             "history_position": 1, "state": "DONE",
             "completed_at_utc": NOW, "discovered_at_utc": NOW},
            {"obligation_id": "lineage-old",
             "generation_id": "lineage-generation",
             "stream_id": lineage_stream, "chain": "solana:mainnet",
             "commitment": "confirmed", "signature": old_signature,
             "wallet_address": A, "kind": "LINEAGE", "scope_key": "scope",
             "history_position": 0, "state": "DONE",
             "completed_at_utc": NOW, "discovered_at_utc": NOW},
            {"obligation_id": "seed-new", "generation_id": "seed-generation",
             "stream_id": seed_stream, "chain": "solana:mainnet",
             "commitment": "confirmed", "signature": new_signature,
             "wallet_address": A, "kind": "SEED_TRADE", "scope_key": A,
             "history_position": 0, "state": "DONE",
             "completed_at_utc": NOW, "discovered_at_utc": NOW},
        ],
    }
    subject = SimpleNamespace(chronology=SimpleNamespace(state=state))

    order = _semantic_chronology_order(subject)

    assert sorted(order, key=order.__getitem__) == [
        "seed-old", "lineage-old", "seed-new"]


def test_bundle_round_trip_hash_and_normalized_evidence(tmp_path):
    original = bundle(history(A, (4, 3, 2)))
    path = write_replay_bundle(original, tmp_path / "bundle.json")
    loaded = load_replay_bundle(path)

    assert loaded == original
    assert loaded.schema_version == REPLAY_BUNDLE_SCHEMA_V1
    assert "chronology" not in loaded.to_dict()
    assert "observed_at_utc" not in loaded.to_dict()["wallets"][0][
        "signatures"][0]
    assert loaded.bundle_id == hashlib.sha256(
        json.dumps(loaded.payload(), sort_keys=True, separators=(",", ":"))
        .encode()).hexdigest()
    assert loaded.wallets[0].signatures[0].evidence.signature == b58(4)


def test_bundle_rejects_hash_tampering_and_contradictory_shared_evidence(
        tmp_path):
    original = bundle(history(A, (3, 2)))
    path = write_replay_bundle(original, tmp_path / "bundle.json")
    value = json.loads(path.read_bytes())
    value["wallets"][0]["signatures"][0]["slot"] = 999
    path.write_text(json.dumps(value), encoding="utf-8")
    with pytest.raises(ValueError, match="contradicts|hash mismatch"):
        load_replay_bundle(path)

    row = history(A, (3,)).signatures[0]
    contradiction = replace(
        row, evidence=replace(row.evidence, source_identifier="different"))
    with pytest.raises(ValueError, match="contradictory evidence"):
        bundle(
            ReplayWalletHistoryV1(A, history(A, ()).boundary, (row,)),
            ReplayWalletHistoryV1(B, history(B, ()).boundary,
                                  (contradiction,)))


def test_provider_replays_exact_pagination_and_explicit_boundary():
    source = bundle(history(A, (6, 5, 4, 3, 2)))
    provider = ReplayRpcProviderV1(source)

    first = provider.get_signatures_for_address(
        A, limit=2, until=b58(1), commitment="confirmed")
    second = provider.get_signatures_for_address(
        A, limit=4, before=first[-1].signature, until=b58(1),
        commitment="confirmed")

    assert [item.signature for item in first] == [b58(6), b58(5)]
    assert [item.signature for item in second] == [
        b58(4), b58(3), b58(2), b58(1)]
    assert provider.get_transaction(b58(4)).signature == b58(4)


def test_clean_runs_are_semantically_identical_and_report_is_valid(tmp_path):
    source = bundle(history(A, (5, 4, 3, 2)))
    one = run_replay(source, tmp_path / "one")
    two = run_replay(source, tmp_path / "two")

    assert semantic(one) == semantic(two)
    assert one["status"] == two["status"] == "COMPLETE"
    assert one["signatures"] == two["signatures"] == {
        "bundle": 4, "discovered": 4, "hydrated": 4, "missing_input": 0}
    assert one["generations"]["by_state"] == {
        "COMMITTED": one["generations"]["total"]}
    assert watermark(one, "SEED")["processed_high_signature"] == b58(5)
    assert _human_summary(one).splitlines()[0] == "REPLAY COMPLETE"
    assert validate_replay_report(json.loads(
        (tmp_path / "one/replay-report.json").read_bytes())) == one


def test_empty_head_is_complete_without_synthetic_transactions(tmp_path):
    report = run_replay(bundle(history(A, ())), tmp_path / "empty")

    assert report["status"] == "COMPLETE"
    assert report["signatures"] == {
        "bundle": 0, "discovered": 0, "hydrated": 0, "missing_input": 0}
    assert report["functional_effects"]["total"] == 0


def test_multipage_chronology_and_small_budget_matrix_converges(tmp_path):
    source = bundle(history(A, (7, 6, 5, 4, 3, 2)))
    large = run_replay(source, tmp_path / "large")
    large_categories = categories(tmp_path / "large")
    cases = (
        ReplayBudgetsV1(
            discovery_pages=1, discovery_page_limit=1,
            discovery_signatures=1, hydration=1, per_wallet=1,
            processing=1, max_cycles=120),
        ReplayBudgetsV1(
            discovery_pages=1, discovery_page_limit=2,
            discovery_signatures=2, hydration=1, per_wallet=1,
            processing=1, max_cycles=120),
        ReplayBudgetsV1(
            discovery_pages=2, discovery_page_limit=1,
            discovery_signatures=2, hydration=2, per_wallet=1,
            processing=2, max_cycles=120),
    )

    for index, budgets in enumerate(cases):
        small = run_replay(
            source, tmp_path / f"small-{index}", budgets=budgets)
        assert small["status"] == "COMPLETE"
        assert "OPERATIONAL_WORK_REMAINS" not in small["warnings"]
        assert semantic(small) == semantic(large)
        assert small["watermarks"] == large["watermarks"]
        assert categories(tmp_path / f"small-{index}") == large_categories

    connection = sqlite3.connect(tmp_path / "small-0/activity.sqlite3")
    try:
        slots = [row[0] for row in connection.execute(
            "SELECT slot FROM wallet_activity_observation ORDER BY slot")]
    finally:
        connection.close()
    assert slots == [2, 3, 4, 5, 6, 7]


def test_small_budget_cap_reports_derived_work_as_incomplete(tmp_path):
    source = bundle(history(A, (7, 6, 5, 4, 3, 2)))
    output = tmp_path / "capped"
    report = run_replay(
        source, output,
        budgets=ReplayBudgetsV1(
            discovery_pages=1, discovery_page_limit=1,
            discovery_signatures=1, hydration=1, per_wallet=1,
            processing=1, max_cycles=57))

    stores = _ReplayStores.open(output)
    try:
        required = _required_discovery_stream_ids(source, stores)
        materialized = {
            item.stream_id for item in stores.work.list_streams()}
        active_lineages = {
            item.lineage_id for item in stores.lineage.list_lineages()
            if item.state in {"ACTIVE", "AMBIGUOUS"}}
        missing_live = []
        for member in stores.lineage.list_wallets():
            if member.lineage_id not in active_lineages:
                continue
            bootstrap_id = stores.work.stream_id(
                source.chain, member.wallet_address, source.commitment,
                "LINEAGE_BOOTSTRAP", member.lineage_id)
            if (stores.work.get_stream(bootstrap_id) is not None and
                    stores.work.lineage_bootstrap_can_handoff(bootstrap_id)):
                live_id = stores.work.stream_id(
                    source.chain, member.wallet_address, source.commitment,
                    "LINEAGE_LIVE", member.lineage_id)
                if live_id not in materialized:
                    missing_live.append(live_id)
    finally:
        stores.close()
    assert required - materialized
    assert missing_live
    assert report["status"] == "INCOMPLETE"
    assert {"MAX_CYCLES_REACHED", "OPERATIONAL_WORK_REMAINS"} <= set(
        report["warnings"])


@pytest.mark.parametrize("restart_at", sorted(RESTART_POINTS))
def test_restart_checkpoints_converge_to_clean_semantics(tmp_path, restart_at):
    source = bundle(history(A, (4, 3, 2)))
    clean = run_replay(source, tmp_path / f"clean-{restart_at}")
    restarted = run_replay(
        source, tmp_path / f"restart-{restart_at}",
        restart_at=restart_at)

    assert semantic(restarted) == semantic(clean)
    assert restarted["status"] == "COMPLETE"
    assert restarted["restart_at"] == restart_at


@pytest.mark.parametrize(
    "restart_at", ("AFTER_DISCOVERY", "BEFORE_GENERATION_COMMIT"))
def test_small_budget_restart_converges_to_clean_semantics(
        tmp_path, restart_at):
    source = bundle(history(A, (4, 3, 2)))
    budgets = ReplayBudgetsV1(
        discovery_pages=1, discovery_page_limit=1,
        discovery_signatures=1, hydration=1, per_wallet=1,
        processing=1, max_cycles=120)
    clean = run_replay(
        source, tmp_path / f"small-clean-{restart_at}", budgets=budgets)
    restarted = run_replay(
        source, tmp_path / f"small-restart-{restart_at}", budgets=budgets,
        restart_at=restart_at)

    assert restarted["status"] == clean["status"] == "COMPLETE"
    assert semantic(restarted) == semantic(clean)
    assert restarted["watermarks"] == clean["watermarks"]


def test_shared_signature_is_idempotent_across_wallets(tmp_path):
    item = replace(
        history(A, (2,)).signatures[0], evidence=shared_evidence(2))
    shared_b = ReplayWalletHistoryV1(
        B, history(B, ()).boundary,
        (replace(item, evidence=item.evidence),))
    report = run_replay(
        bundle(ReplayWalletHistoryV1(
            A, history(A, ()).boundary, (item,)), shared_b),
        tmp_path / "shared")

    assert report["signatures"]["bundle"] == 2
    assert report["signatures"]["discovered"] == 1
    assert report["status"] == "COMPLETE"


def test_multiple_lineage_scopes_remain_isolated(tmp_path):
    source = bundle(
        history(A, (3, 2)),
        lineage_scopes=(lineage_scope("lineage:a"),
                        lineage_scope("lineage:b", root_number=101)))
    report = run_replay(source, tmp_path / "lineages")

    assert report["lineage"]["lineages"] >= 2
    assert report["obligations"]["by_kind"]["LINEAGE"] >= 4
    connection = sqlite3.connect(tmp_path / "lineages/wallet-rpc-work.sqlite3")
    try:
        scopes = {row[0] for row in connection.execute("""
            SELECT scope_key FROM wallet_rpc_discovery_stream_v1
             WHERE purpose='LINEAGE_BOOTSTRAP'
        """)}
    finally:
        connection.close()
    assert {"lineage:a", "lineage:b"} <= scopes


def test_only_observable_lineage_requires_future_live_stream(tmp_path):
    active_scope = lineage_scope("lineage:active", slot=2)
    terminal_scope = lineage_scope(
        "lineage:terminal", slot=2, root_number=101)
    terminal_scope = replace(
        terminal_scope,
        lineage=replace(terminal_scope.lineage, state="COMPLETED"),
        members=tuple(replace(item, state="COMPLETED")
                      for item in terminal_scope.members))
    active = run_replay(
        bundle(history(A, (2,)), lineage_scopes=(active_scope,)),
        tmp_path / "active")
    terminal = run_replay(
        bundle(history(A, (2,)), lineage_scopes=(terminal_scope,)),
        tmp_path / "terminal")

    assert active["status"] == terminal["status"] == "COMPLETE"
    assert watermark(active, "LINEAGE_LIVE", "lineage:active")
    assert not any(item["scope_key"] == "lineage:terminal"
                   for item in terminal["watermarks"])


def test_semantic_digest_distinguishes_lineage_live_stream_state(tmp_path):
    output = tmp_path / "stream-digest"
    report = run_replay(bundle(history(A, (2,))), output)
    stores = _ReplayStores.open(output)
    try:
        streams = stores.work.list_streams()
        baseline_categories = _semantic_categories(stores)
    finally:
        stores.close()
    live = next(item for item in streams if item.purpose == "LINEAGE_LIVE")
    missing_categories = deepcopy(baseline_categories)
    missing_categories["cursors_watermarks"]["streams"] = _semantic_streams(
        [item for item in streams if item.stream_id != live.stream_id])
    missing_categories["cursors_watermarks"]["watermarks"] = [
        item for item in missing_categories["cursors_watermarks"]["watermarks"]
        if not (item["purpose"] == live.purpose and
                item["scope_key"] == live.scope_key and
                item["wallet_address"] == live.wallet_address)]
    different_categories = deepcopy(baseline_categories)
    changed_streams = [
        replace(item, processed_high_signature=b58(999),
                processed_high_slot=999)
        if item.stream_id == live.stream_id else item
        for item in streams
    ]
    different_categories["cursors_watermarks"]["streams"] = \
        _semantic_streams(changed_streams)
    changed_watermark = next(item for item in
        different_categories["cursors_watermarks"]["watermarks"] if (
            item["purpose"] == live.purpose and
            item["scope_key"] == live.scope_key and
            item["wallet_address"] == live.wallet_address))
    changed_watermark["processed_high_signature"] = b58(999)
    changed_watermark["processed_high_slot"] = 999

    baseline = category_and_semantic_digest(baseline_categories)
    missing = category_and_semantic_digest(missing_categories)
    different = category_and_semantic_digest(different_categories)
    assert baseline == (
        report["category_digests"]["cursors_watermarks"],
        report["semantic_digest"])
    assert len({baseline[0], missing[0], different[0]}) == 3
    assert len({baseline[1], missing[1], different[1]}) == 3


def test_functional_change_changes_semantic_digest(tmp_path):
    buy = bundle(history(A, (2,)))
    changed_history = history(A, (2,))
    changed_item = changed_history.signatures[0]
    changed_item = replace(
        changed_item,
        evidence=evidence(2, wallet=A, target=75, quote=-40))
    changed = bundle(ReplayWalletHistoryV1(
        A, changed_history.boundary, (changed_item,)))

    assert run_replay(buy, tmp_path / "buy")["semantic_digest"] != \
        run_replay(changed, tmp_path / "changed")["semantic_digest"]


def test_output_guard_rejects_production_paths_before_writing():
    for path in (
            ROOT / "data/prospective",
            ROOT / "data/runtime/replay",
            ROOT / "data/trenches.db"):
        with pytest.raises(ValueError, match="production data path"):
            validate_replay_output_directory(path)


def test_activity_export_rejects_product_bundle_destination(tmp_path):
    source = tmp_path / "activity.sqlite3"
    with pytest.raises(ValueError, match="production data path"):
        export_activity_history_bundle(
            source, ROOT / "data/prospective/replay-bundle.json",
            wallets=(A,), limit=2,
            quote_policy=ReplayQuotePolicyV1((USDC,), False, False))
    assert not (ROOT / "data/prospective/replay-bundle.json").exists()


def _observation(number):
    return SolanaWalletActivityObservationV1(
        A, b58(number), number, NOW, True, "legacy", "confirmed",
        True, True, f"{number:064x}", f"{number + 1:064x}",
        0, None, (), NOW, "fixture:replay-export")


def test_activity_export_is_read_only_and_marks_missing_hydration(tmp_path):
    source = tmp_path / "activity.sqlite3"
    with SolanaWalletActivityStoreV1(source) as store:
        store.append_batch_and_advance(
            tuple(_observation(number) for number in (2, 3, 4)),
            SolanaWalletActivityCursorV1(
                A, b58(4), 4, "confirmed", NOW))
    before = hashlib.sha256(source.read_bytes()).hexdigest()

    exported = export_activity_history_bundle(
        source, tmp_path / "bundle.json", wallets=(A,), limit=2,
        quote_policy=ReplayQuotePolicyV1((USDC,), False, False))

    assert hashlib.sha256(source.read_bytes()).hexdigest() == before
    assert len(exported.wallets[0].signatures) == 2
    assert all(item.evidence is None and item.hydration_error == "UNAVAILABLE"
               for item in exported.wallets[0].signatures)
    report = run_replay(exported, tmp_path / "historical")
    assert report["status"] == "INCOMPLETE"
    assert report["signatures"]["missing_input"] == 2
    assert watermark(report, "SEED")["processed_high_signature"] == b58(2)
    assert report["cursors"][0]["newest_seen_signature"] == b58(2)
    summary = _human_summary(report)
    assert summary.splitlines()[0] == "REPLAY INCOMPLETE"
    assert "NOT_REPLAYABLE" in summary
    assert "MISSING_INPUT:SOLANA_TRANSACTION_EVIDENCE" in summary
    assert hashlib.sha256(source.read_bytes()).hexdigest() == before


def test_replay_provider_never_needs_network(monkeypatch, tmp_path):
    import socket
    import urllib.request

    def forbidden(*_args, **_kwargs):
        raise AssertionError("network access attempted")

    monkeypatch.setattr(socket, "create_connection", forbidden)
    monkeypatch.setattr(urllib.request, "urlopen", forbidden)
    report = run_replay(bundle(history(A, (2,))), tmp_path / "offline")
    assert report["status"] == "COMPLETE"
