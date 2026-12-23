from contextlib import ExitStack, closing
from functools import partial
import json
import sqlite3
from types import SimpleNamespace

import pytest

from m3m3.campaign import offline_replay_v1, prospective_calibration_campaign_v1 as campaign
from m3m3.campaign import shadow_decision_runtime_v1 as runtime_module
from m3m3.campaign.campaign_reassessment_v2 import reassess_campaign_v2
from m3m3.campaign.prospective_evidence_capture_v1 import ProspectiveCaptureConfigV1, ProspectiveEvidenceCaptureV1
from m3m3.decision.prospective_evidence_contract_v1 import ProspectiveCapturePolicyV1
from m3m3.campaign.durable_decision_intake_bridge_v1 import (
    DurableDecisionIntakeBridgePathsV1, DurableDecisionIntakeBridgeV1,
)
from m3m3.campaign.local_settings_v1 import LocalSettingsStoreV1
from m3m3.campaign.shadow_decision_runtime_v1 import (
    replay_shadow_decision_runtime_v1,
    snapshot_shadow_decision_runtime_for_replay_v1, snapshot_shadow_decision_segment_for_replay_v1,
)
from m3m3.decision.shadow_decision_runtime_contract_v1 import (
    MAX_RUNTIME_QUEUED_TRIGGERS, ShadowDecisionFailureCodeV1, ShadowDecisionRuntimeCrashV1,
    ShadowDecisionRuntimeErrorV1, ShadowDecisionRuntimePolicyV1, ShadowDecisionRuntimeSafetyErrorV1,
)
from m3m3.decision.signal_contract_v1 import canonical_digest
from m3m3.storage.decision_intake_bridge_state_v1 import DecisionIntakeBridgeStateStoreV1
from m3m3.storage.shadow_decision_runtime_state_v1 import ShadowDecisionRuntimeStateErrorV1
from m3m3.storage.signal_source_history_v1 import SignalSourceHistoryStoreV1
from tests.fakes_capture_worker_v1 import FakeCaptureWorkerV1

from test_campaign_reassessment_v2 import fakes as reassessment_fakes
from test_prospective_evidence_capture_v1 import _at as market_at, _complete_series
from test_shadow_decision_runtime_v1 import (
    HEAD, T0, T1, T2, T3, TOKEN_A, TOKEN_B,
    _close_runtime_frontier, _populate, _runtime, _strict_runtime, _trigger,
)
from test_signal_expiry_v1 import _at, _campaign_trigger, _record


def _policy(limit=1, **kwargs):
    return ShadowDecisionRuntimePolicyV1(max_runtime_queued_triggers=limit, **kwargs)


def test_k08_committed_load_receipt(tmp_path):
    root = tmp_path / "runtime"
    with SignalSourceHistoryStoreV1(tmp_path / "source.sqlite3") as history:
        with _strict_runtime(root, history, runtime_policy=_policy()) as runtime:
            runtime.admit(_trigger())
            rejected = runtime.admit(_trigger(order=2))
            assert rejected.state.value == "NOT_ADMITTED_LOAD"
        with closing(sqlite3.connect(root / "state/runtime.sqlite3")) as db:
            receipt, digest = db.execute(
                "SELECT load_rejection_json, load_rejection_digest "
                "FROM shadow_decision_runtime_item_v1 WHERE evaluation_id=?",
                (rejected.evaluation_id,),
            ).fetchone()
    assert digest == canonical_digest(json.loads(receipt))


@pytest.mark.parametrize(("cap", "waiting", "rejections"), [
    (None, [148, 297, 446, 595], [0, 0, 0, 0]),
    (64, [62, 62, 62, 62], [86, 235, 384, 533]),
])
def test_pending_growth_and_bound_in_the_same_synthetic_load(tmp_path, cap, waiting, rejections):
    policy = _policy(cap, max_pending_global=2, max_pending_per_token=1, max_evaluations_per_cycle=1)
    with SignalSourceHistoryStoreV1(tmp_path / "source.sqlite3") as history:
        _populate(history, TOKEN_A)
        with _runtime(tmp_path / "runtime", history, runtime_policy=policy) as runtime:
            for cycle in range(4):
                for order in range(150 * cycle + 1, 150 * (cycle + 1) + 1):
                    runtime.admit(_trigger(order=order))
                report = runtime.process_cycle(now_utc=T1)
                assert report["pending"] == waiting[cycle] + 1
                assert report["admission"]["WAITING"] == waiting[cycle]
                assert report["states"].get("NOT_ADMITTED_LOAD", 0) == rejections[cycle]
                assert report["evaluations_committed"] == cycle + 1
            assert runtime.state.runtime_item_count() == 600
            assert runtime.ledger.entries_total == 4


def test_per_chain_cap_retains_admitted_slot_rules_and_reassignment(tmp_path):
    with SignalSourceHistoryStoreV1(tmp_path / "source.sqlite3") as history:
        policy = _policy(3, max_pending_global=3, max_pending_per_token=1)
        with _strict_runtime(tmp_path / "runtime", history, runtime_policy=policy) as runtime:
            pressure = runtime.process_cycle(now_utc=T1)["queue_pressure"]
            assert pressure["max_runtime_queued_triggers"] == 3
            assert all(pressure[field] == 0 for field in ("accepted", "admitted", "waiting", "queued", "not_admitted_load"))
            hot = [runtime.admit(_trigger(order=n)) for n in range(1, 3)]
            quiet = runtime.admit(_trigger(TOKEN_B, order=3))
            assert [item.admission_state.value for item in (*hot, quiet)] == ["ADMITTED", "WAITING", "ADMITTED"]
            assert runtime.admit(_trigger(TOKEN_B, order=4)).state.value == "NOT_ADMITTED_LOAD"
            other = [runtime.admit(_campaign_trigger("robinhood", index, T0)) for index in range(1, 5)]
            assert [item.admission_state.value for item in other] == [
                "ADMITTED", "WAITING", "WAITING", "NOT_ADMITTED_LOAD",
            ]
            counts = runtime.state.queue_metrics_by_chain()
            runtime.state.rebalance_canonical_drain_admission(now_utc=T1)
            assert runtime.state.queue_metrics_by_chain() == counts
            assert [row["queued"] for row in counts.values()] == [3, 3]
            assert runtime.state.pending_count() == 6
            assert runtime.admit(other[3].trigger) == other[3]


def test_cap_one_atomic_receipt_and_prepared_slot_across_restart(tmp_path):
    root = tmp_path / "runtime"
    policy = _policy()
    first, overflow = _trigger(), _trigger(order=2)
    with SignalSourceHistoryStoreV1(tmp_path / "source.sqlite3") as history:
        _populate(history, TOKEN_A)
        with _strict_runtime(root, history, runtime_policy=policy) as runtime:
            accepted = runtime.admit(first)
            # Fail after the runtime trigger, item and tally have all been written.
            runtime.state._connection.execute("""
                CREATE TEMP TRIGGER break_receipt BEFORE UPDATE OF load_rejection_json
                ON shadow_decision_runtime_item_v1 BEGIN SELECT RAISE(ABORT,'injected'); END
            """)
            with pytest.raises(sqlite3.IntegrityError, match="injected"):
                runtime.admit(overflow)
            assert runtime.state.known_trigger_ids() == {first.trigger_id}
            assert runtime.state.queue_metrics_by_chain()["solana"]["not_admitted_load"] == 0
            _close_runtime_frontier(runtime, (first,))
            with pytest.raises(ShadowDecisionRuntimeCrashV1):
                runtime.process_cycle(now_utc=T1, crash_point="AFTER_LEDGER_PREPARE")
            assert runtime.state.get_item(accepted.evaluation_id).state.value == "LEDGER_PENDING"
            runtime.state._connection.execute("DROP TRIGGER break_receipt")
            rejected = runtime.admit(overflow)
            assert rejected.state.value == "NOT_ADMITTED_LOAD"
            assert runtime.state.pending_count() == 1
            assert runtime.ledger.entries_total == 0
            with pytest.raises(ShadowDecisionRuntimeSafetyErrorV1, match="SOURCE_NOT_QUIESCENT"):
                snapshot_shadow_decision_runtime_for_replay_v1(runtime)
        with _strict_runtime(root, history, runtime_policy=policy) as resumed:
            assert resumed.ledger.entries_total == 1
            assert resumed.state.pending_count() == 0
            assert resumed.admit(overflow) == rejected
            new = resumed.admit(_trigger(order=3))
            assert new.admission_state.value == "ADMITTED"
            assert resumed.state.cursors()[0]["trigger_id"] == accepted.trigger.trigger_id
            assert not resumed.ledger.list_by_evaluation_id(rejected.evaluation_id)
        with pytest.raises(ShadowDecisionRuntimeStateErrorV1, match="policy/schema"):
            _strict_runtime(root, history, runtime_policy=_policy(2))


def test_retry_holds_its_slot_and_failed_does_not_look_like_overload(tmp_path):
    def retry(_):
        raise ShadowDecisionRuntimeErrorV1(ShadowDecisionFailureCodeV1.MISSING_SOURCE, transient=True)

    with SignalSourceHistoryStoreV1(tmp_path / "source.sqlite3") as history:
        with _runtime(tmp_path / "runtime", history, runtime_policy=_policy(max_retries=1), provider=retry) as rt:
            item = rt.admit(_trigger())
            assert rt.process_cycle(now_utc=T1)["states"] == {"DEFERRED": 1}
            assert rt.admit(_trigger(order=2)).state.value == "NOT_ADMITTED_LOAD"
            assert rt.process_cycle(now_utc=T2)["states"] == {"FAILED": 1, "NOT_ADMITTED_LOAD": 1}
            assert rt.state.pending_count() == 0
            assert rt.admit(_trigger(order=3)).admission_state.value == "ADMITTED"
            assert rt.state.get_item(item.evaluation_id).attempt_count == 2


def test_capture_discovers_only_a_real_ledger_effect(tmp_path):
    root = tmp_path / "runtime"
    with SignalSourceHistoryStoreV1(tmp_path / "source.sqlite3") as history:
        with _runtime(root, history, runtime_policy=_policy()) as rt:
            accepted = rt.admit(_trigger(at=market_at(0)))
            rejected = rt.admit(_trigger(at=market_at(0), order=2))
            assert rejected.state.value == "NOT_ADMITTED_LOAD"
            rt.process_cycle(now_utc=market_at(1), record_telemetry=False)
            entry, = rt.ledger.entries()
            assert entry.content.evaluation_id == accepted.evaluation_id
    fused = tmp_path / "fused.sqlite3"
    _complete_series(fused, TOKEN_A)
    config = ProspectiveCaptureConfigV1(
        root, fused, HEAD, ProspectiveCapturePolicyV1(horizons_seconds=(300,)),
        dataset_builds_enabled=False,
    )
    with ProspectiveEvidenceCaptureV1(root=tmp_path / "capture", config=config, allow_test_root=True) as capture:
        capture.cycle(boundary_utc=market_at(500))
        task, = capture.state.tasks()
        observed, = capture.outcomes.observations()
        assert task.ledger_entry_id == observed.ledger_entry_id == entry.ledger_entry_id


@pytest.mark.parametrize("rejected_position", [0, 1, 2])
def test_canonical_full_and_rolling_replay_keeps_actual_order(tmp_path, rejected_position):
    with SignalSourceHistoryStoreV1(tmp_path / "source.sqlite3") as history:
        _populate(history, TOKEN_A)
        triggers = [_trigger(order=i + 1) for i in range(3)]
        with _strict_runtime(tmp_path / "runtime", history, runtime_policy=_policy(2)) as rt:
            survivors = [rt.admit(trigger) for i, trigger in enumerate(triggers) if i != rejected_position]
            rejected = rt.admit(triggers[rejected_position])
            _close_runtime_frontier(rt, triggers)
            assert rt.process_cycle(now_utc=T1)["states"] == {"LEDGER_COMMITTED": 2, "NOT_ADMITTED_LOAD": 1}
            assert rejected.decision is None and rejected.attempt_count == 0
            assert [e.content.evaluation_id for e in rt.ledger.entries()] == [i.evaluation_id for i in survivors]
            assert rt.state.cursors()[0]["trigger_id"] == survivors[-1].trigger.trigger_id
            sequence = position = 0
            digest = None
            for index in range(3):
                snapshot, sequence = snapshot_shadow_decision_segment_for_replay_v1(
                    rt, after_sequence=sequence, after_position=position, prefix_digest=digest, limit=1,
                )
                result = replay_shadow_decision_runtime_v1(
                    snapshot=snapshot, replay_root=tmp_path / "rolling", allow_test_root=True, incremental=True,
                )
                assert result["status"] == "MATCH"
                assert result["actual_count"] == (index != rejected_position)
                assert result["not_admitted_load"] == (index == rejected_position)
                position, digest = result["verified_position"], result["verified_signal_digest"]
            full = replay_shadow_decision_runtime_v1(rt, replay_root=tmp_path / "full", allow_test_root=True)
            assert (position, sequence) == (3, 2)
            assert full["status"] == "MATCH" and full["verified_signal_digest"] == digest


@pytest.mark.parametrize(("boundary", "expired"), [(T1, 0), (_at(10, microseconds=1), 1)])
def test_cap_and_expiry_preserve_exact_boundary_and_all_terminal_replay(tmp_path, boundary, expired):
    with SignalSourceHistoryStoreV1(tmp_path / "source.sqlite3") as history:
        with _strict_runtime(tmp_path / "runtime", history, runtime_policy=_policy(signal_validity_seconds=10)) as rt:
            first = rt.admit(_trigger())
            rejected = rt.admit(_trigger(order=2))
            _close_runtime_frontier(rt, (first.trigger, rejected.trigger))
            result = rt.process_cycle(now_utc=boundary, record_telemetry=False)
            assert result["expired"] == expired and result["pending"] == 0
            assert rt.process_cycle(now_utc=T0)["clock_behind"]
            replay = replay_shadow_decision_runtime_v1(rt, replay_root=tmp_path / "replay", allow_test_root=True)
            assert replay["status"] == "MATCH"
            assert (replay["expired_count"], replay["not_admitted_load"], replay["actual_count"]) == (expired, 1, 1 - expired)


@pytest.mark.parametrize("corruption", ["missing", "depth", "limit", "source", "time", "effect", "tally", "position"])
def test_replay_fails_closed_on_load_proof_contradictions(tmp_path, corruption):
    with SignalSourceHistoryStoreV1(tmp_path / "source.sqlite3") as history:
        with _strict_runtime(tmp_path / "runtime", history, runtime_policy=_policy()) as rt:
            first, rejected = (rt.admit(_trigger(order=n)) for n in (1, 2))
            _close_runtime_frontier(rt, (first.trigger, rejected.trigger))
            rt.process_cycle(now_utc=T1, record_telemetry=False)
            db = rt.state._connection
            table = "shadow_decision_runtime_item_v1"
            updates = {"missing": "load_rejection_digest=NULL", "effect": "decision_json='{}'", "position": "closed_position=NULL"}
            if corruption in updates:
                db.execute(f"UPDATE {table} SET {updates[corruption]} WHERE evaluation_id=?", (rejected.evaluation_id,))
            elif corruption == "tally":
                db.execute("UPDATE shadow_decision_runtime_queue_counts_v1 SET item_count=0 WHERE state='NOT_ADMITTED_LOAD'")
            else:
                row = db.execute(f"SELECT load_rejection_json FROM {table} WHERE evaluation_id=?", (rejected.evaluation_id,)).fetchone()
                receipt = json.loads(row[0])
                field, value = {
                    "depth": ("queued_at_admission", None), "limit": ("max_runtime_queued_triggers", 2),
                    "source": ("source_digest", "f" * 64), "time": ("assessed_at_utc", T3),
                }[corruption]
                receipt[field] = value
                db.execute(f"UPDATE {table} SET load_rejection_json=?,load_rejection_digest=? WHERE evaluation_id=?",
                           (json.dumps(receipt), canonical_digest(receipt), rejected.evaluation_id))
            for freeze in (snapshot_shadow_decision_runtime_for_replay_v1,
                           partial(snapshot_shadow_decision_segment_for_replay_v1, after_sequence=0)):
                if corruption == "tally" and isinstance(freeze, partial):
                    continue
                with pytest.raises((ShadowDecisionRuntimeStateErrorV1, ShadowDecisionRuntimeSafetyErrorV1)):
                    freeze(rt)


def test_rolling_stops_at_unresolved_head_even_with_later_durable_load_rejection(tmp_path):
    with SignalSourceHistoryStoreV1(tmp_path / "source.sqlite3") as history:
        with _strict_runtime(tmp_path / "runtime", history, runtime_policy=_policy(signal_validity_seconds=10)) as rt:
            first, rejected = (rt.admit(_trigger(at=T2, order=n)) for n in (1, 2))
            _close_runtime_frontier(rt, (first.trigger, rejected.trigger))
            rt.process_cycle(now_utc=T1, record_telemetry=False)
            snapshot, last = snapshot_shadow_decision_segment_for_replay_v1(rt, after_sequence=0)
            assert snapshot.triggers == () and last == 0
            with pytest.raises(ShadowDecisionRuntimeSafetyErrorV1, match="NOT_QUIESCENT"):
                snapshot_shadow_decision_runtime_for_replay_v1(rt)
            rt.process_cycle(now_utc=T3, record_telemetry=False)
            snapshot, last = snapshot_shadow_decision_segment_for_replay_v1(rt, after_sequence=0)
            assert snapshot.triggers == (first.trigger, rejected.trigger) and last == 1


def test_opt_in_sql_counts_rebalance_and_selection_ignore_terminal_history(tmp_path):
    def vm_steps(db, operation):
        calls = []

        def tick():
            calls.append(1)
            return 0

        db.set_progress_handler(tick, 1)
        try:
            operation()
        finally:
            db.set_progress_handler(None, 0)
        return len(calls)

    measured = []
    for history_size in (0, 512, 2048):
        with SignalSourceHistoryStoreV1(tmp_path / f"source{history_size}.sqlite3") as history:
            with _strict_runtime(tmp_path / f"runtime{history_size}", history, runtime_policy=_policy()) as rt:
                assert rt.state.pending_count() == 0
                first = rt.admit(_trigger(at=T2, order=history_size + 1))
                rejected = [rt.admit(_trigger(order=n)) for n in range(1, history_size + 1)]
                _close_runtime_frontier(rt, tuple(item.trigger for item in (*rejected, first)))
                db = rt.state._connection

                def queue_operations():
                    assert rt.state.pending_count() == 1
                    assert rt.state.compact_stats(now_utc=T2)["pending"] == 1
                    assert rt.state.stats(now_utc=T2, token_maps=False)["pending"] == 1
                    assert rt.state.token_queue_summary(per_token_limit=1)["tokens"] == 1
                    assert rt.state.rebalance_canonical_drain_admission(now_utc=T2)["after_admitted"] == 1
                    assert rt.state.closed_ready_items(now_utc=T2, limit=1) == (rt.state.get_item(first.evaluation_id),)
                    assert rt.admit(_trigger(order=history_size + 2)).state.value == "NOT_ADMITTED_LOAD"

                hot = vm_steps(db, queue_operations)
                negative = vm_steps(db, lambda: db.execute(
                    "SELECT COUNT(*) FROM shadow_decision_runtime_item_v1 WHERE state='NOT_ADMITTED_LOAD'"
                ).fetchone())
                measured.append((history_size, hot, negative))
    print("terminal rows, queue VM steps, history-scan VM steps:", measured)
    assert max(row[1] for row in measured) <= min(row[1] for row in measured) + 100
    assert measured[-1][2] > measured[0][2] + 4000


@pytest.mark.parametrize("value", [False, True, 0, -1, 1.5, "5", MAX_RUNTIME_QUEUED_TRIGGERS + 1])
def test_rejects_invalid_limit(value):
    for factory in (campaign.CampaignPolicyV1, ShadowDecisionRuntimePolicyV1):
        with pytest.raises(ValueError, match="max_runtime_queued_triggers"):
            factory(max_runtime_queued_triggers=value)


@pytest.mark.parametrize("foreground", [False, True])
def test_settings_cli_and_resume_freeze_optional_queue_limit(tmp_path, monkeypatch, foreground):
    assert "max_runtime_queued_triggers" not in campaign.CampaignPolicyV1().to_dict()
    assert "max_runtime_queued_triggers" not in _policy(None).to_dict()
    monkeypatch.setattr(campaign, "_repo_root", lambda: tmp_path)
    monkeypatch.setattr(campaign, "_git_head", lambda: HEAD)
    settings = LocalSettingsStoreV1(tmp_path)
    settings.update_campaign({"max_runtime_queued_triggers": 5})
    seen = []
    expected = 5 if foreground else 1

    def run(manager):
        seen.append(manager.paths)
        assert campaign._policy_from_contract(manager.contract).max_runtime_queued_triggers == expected
        for chain in campaign.CHAINS:
            manager.bridges[chain] = SimpleNamespace(paths=SimpleNamespace(risk_context_json=tmp_path / "risk.json"))
            assert manager._runtime_config(chain, None).runtime_policy.max_runtime_queued_triggers == expected
        return 0

    def spawn(paths):
        settings.update_campaign({"max_runtime_queued_triggers": 66})
        assert campaign.main(["run", "--campaign-id", paths.campaign_id]) == 0
        return 123

    monkeypatch.setattr(campaign.ProspectiveCalibrationCampaignV1, "run", run)
    monkeypatch.setattr(campaign, "_spawn_manager", spawn)
    monkeypatch.setattr(campaign, "_wait_for_state", lambda *args: {"state": "RUNNING"})
    monkeypatch.setattr(campaign, "campaign_status_v1", lambda *args: {"state": "RUNNING"})
    monkeypatch.setattr(campaign, "assert_resumable_v1", lambda *args: None)
    flags = ["--foreground"] if foreground else ["--max-runtime-queued-triggers", "1"]
    assert campaign.main(["start", "--campaign-id", "queue-lab", "--duration-seconds", "100",
                          "--checkpoint-interval", "10", *flags]) == 0
    assert campaign.main(["resume", "--campaign-id", "queue-lab"]) == 0
    assert seen[0] == seen[1]
    with pytest.raises(ValueError, match="CAMPAIGN_EFFECTIVE_POLICY_MISMATCH"):
        campaign.ProspectiveCalibrationCampaignV1(
            seen[0], campaign.CampaignPolicyV1(duration_seconds=100, checkpoint_interval_seconds=10),
        )


@pytest.mark.parametrize("reuse", (False, True))
def test_intake_order_checkpoint_drain_and_offline_replay(tmp_path, monkeypatch, reuse):
    monkeypatch.setattr(runtime_module, "_repo_root", lambda: tmp_path)
    monkeypatch.setattr(campaign, "utc_now", lambda: T3)
    if reuse:
        monkeypatch.setattr(campaign, "_git_head", lambda: HEAD)
    monkeypatch.setattr(campaign, "ROLLING_REPLAY_SEGMENT_LIMIT", 1)
    paths = campaign.create_campaign_v1(
        "queue-lab", campaign.CampaignPolicyV1(max_runtime_queued_triggers=1, close_reuse_rolling_proofs=reuse),
        repository_root=tmp_path, code_head=HEAD, created_at_utc=T0,
    )
    manager = campaign.ProspectiveCalibrationCampaignV1(paths)
    with campaign.FeatureEvidenceStoreV1(paths.feature_root / "feature-evidence.sqlite3"):
        pass
    monkeypatch.setattr(manager, "_final_sqlite_cleanup", lambda **_: {
        "open_writers": 0, "orphan_processes": 0, "residual_sidecars": [],
    })
    with ExitStack() as stack:
        for chain in campaign.CHAINS:
            intake = DurableDecisionIntakeBridgePathsV1.create(paths.intake_root(chain), allow_test_root=True)
            with SignalSourceHistoryStoreV1(intake.history_db):
                pass
            state = stack.enter_context(DecisionIntakeBridgeStateStoreV1(
                intake.state_db, policy_digest="test", risk_seed_digest="test",
            ))
            # Durable intake arrival order differs from chronological publication order.
            for index, at in ((2, T1), (1, T0), (3, T2)):
                _record(state, _campaign_trigger(chain, index, at))
            state.close_publication_frontier(closed_through_utc=T1, producer_closed_at_utc=T2, closed_prefix=True)
            def close_bridge(*, clean, store=state):
                store.close_clean() if clean else store.close()

            bridge = SimpleNamespace(
                chain=chain, state=state, paths=intake, strict_evidence=False, admission=None,
                publish_exports=lambda: None, close=close_bridge,
            )
            bridge.freeze_existing_publication_frontier = partial(
                DurableDecisionIntakeBridgeV1.freeze_existing_publication_frontier, bridge,
            )
            manager.bridges[chain] = bridge
            manager.capture_workers[chain] = FakeCaptureWorkerV1(SimpleNamespace(
                cycle=lambda **_: {}, close=lambda **_: None,
            ))

        manager._reopen_main_thread_runtimes_after_parallel_drain()
        def close_open_runtimes():
            if not getattr(manager, "_pipeline_closed", False):
                manager._close_main_thread_runtimes_for_parallel_drain()

        stack.callback(close_open_runtimes)
        for rt in manager.runtimes.values():
            yielded = rt.process_cycle(now_utc=T2, should_yield=lambda: len(rt.state.known_trigger_ids()) == 1)
            assert yielded == {"deadline_reached": True}
        manager._close_main_thread_runtimes_for_parallel_drain()
        manager._reopen_main_thread_runtimes_after_parallel_drain()
        for chain, rt in manager.runtimes.items():
            telemetry = rt.process_cycle(now_utc=T2)
            assert telemetry["runtime_queue"][chain]["not_admitted_load"] == 2
            assert rt.state.cursors()[0]["trigger_id"] == _campaign_trigger(chain, 2, T1).trigger_id
        rolled = manager._rolling_replay()
        assert all(row["verified_position"] == 1 and row["verified_sequence"] == 0
                   for row in rolled["chains"].values())
        if reuse:
            assert all("close_replay_proof" in row for row in rolled["chains"].values())
        campaign._transition(paths, "STOPPING")
        checkpoint = manager._run_finalization([])
        drained = json.loads((paths.root / "reports/drain-progress.jsonl").read_text(encoding="utf-8").splitlines()[-1])
        assert drained["blocking_total"] == drained["admitted_delta"] == 0
        assert checkpoint["identity_audit"]["failures"] == 0
        assert "RUNTIME_LOAD_REJECTIONS_PRESENT" in checkpoint["readiness"]["blockers"]
        expected_counts = {
            "accepted": 1, "admitted": 0, "waiting": 0, "queued": 0,
            "configured_limit": 1, "not_admitted_load": 2,
        }
        assert checkpoint["durable_counts"]["runtime_queue"] == dict.fromkeys(campaign.CHAINS, expected_counts)
        assert all(row["runtime_queue"] == expected_counts for row in drained["per_chain"].values())
        final = json.loads((paths.root / "reports/replay.json").read_text(encoding="utf-8"))
        assert final["status"] == "MATCH"
        for chain in final["chains"].values():
            assert chain["status"] == "MATCH" and chain["not_admitted_load"] == 1
            assert chain["source_not_admitted_load"] == 2 and chain["verified_position"] == 3

    campaign._transition(paths, "CLOSED")
    replay = offline_replay_v1.offline_replay_campaign_v1(paths, work_dir=tmp_path / "offline", executed_code_head=HEAD)
    assert replay["status"] == "MATCH" and replay["sources_unchanged"] and replay["code_head_match"]
    assert all(row["actual_count"] == 1 and row["not_admitted_load"] == 2 for row in replay["chains"].values())
    build, reassess = reassessment_fakes(dict.fromkeys(campaign.CHAINS, ("READY_FOR_CALIBRATION", [])), [])
    summary = reassess_campaign_v2(paths, generated_at_utc=T3, build_dataset=build, reassess=reassess)
    assert summary["readiness"] == {"verdict": "NOT_READY", "blockers": [
        "robinhood:RUNTIME_LOAD_REJECTIONS_PRESENT", "solana:RUNTIME_LOAD_REJECTIONS_PRESENT",
    ]}
    bridge_db = paths.intake_root("solana") / "bridge-state.sqlite3"
    with closing(sqlite3.connect(bridge_db)) as connection:
        connection.execute("UPDATE decision_intake_trigger_v1 SET trigger_json='{}' WHERE trigger_id=?",
                           (_campaign_trigger("solana", 1, T0).trigger_id,))
        connection.commit()
    invalid = offline_replay_v1.offline_replay_campaign_v1(
        paths, work_dir=tmp_path / "invalid", executed_code_head=HEAD, chains=("solana",),
    )
    assert invalid["status"] == "ERROR"

def test_sealed_signal_prefix_rebinding_matches_full_replay(tmp_path):
    with SignalSourceHistoryStoreV1(tmp_path / "source.sqlite3") as history:
        _populate(history, TOKEN_A)
        triggers = [_trigger(order=index + 1) for index in range(3)]
        with _strict_runtime(tmp_path / "runtime", history, runtime_policy=_policy(2)) as source:
            for trigger in triggers:
                source.admit(trigger)
            _close_runtime_frontier(source, triggers)
            source.process_cycle(now_utc=T1)
            prefix, _ = snapshot_shadow_decision_segment_for_replay_v1(source, after_sequence=0, limit=1)
            seed = tmp_path / "seed"
            prefix_result = replay_shadow_decision_runtime_v1(
                snapshot=prefix, replay_root=seed, allow_test_root=True, incremental=True,
            )
            segment = {"position": 1, "digest": runtime_module.replay_segment_content_v1(prefix)}
            tail, head = runtime_module.freeze_close_signal_replay_v1(source, [segment], check_budget=lambda: 30)
            full_snapshot, _ = runtime_module.freeze_close_signal_replay_v1(source, [], check_budget=lambda: 30)
            changed, _ = runtime_module.freeze_close_signal_replay_v1(
                source, [{**segment, "digest": "tampered"}], check_budget=lambda: 30,
            )
            assert tail.signal_boundary.start_position == 1
            assert changed.digest == full_snapshot.digest
            tail_result = replay_shadow_decision_runtime_v1(
                snapshot=tail, replay_root=seed, allow_test_root=True, incremental=True,
            )
            full_result = replay_shadow_decision_runtime_v1(
                snapshot=full_snapshot, replay_root=tmp_path / "full", allow_test_root=True,
            )
            for key in ("status", "head_sequence", "head_entry_hash", "verified_position", "verified_signal_digest"):
                assert tail_result[key] == full_result[key]
            for counter in ("actual_count", "expected_count", "not_admitted_load", "expired_count"):
                assert prefix_result[counter] + tail_result[counter] == full_result[counter]
            assert head["not_admitted_load"] == full_result["not_admitted_load"]
