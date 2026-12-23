"""Admission equivalence against the pre-B7a implementation."""
from __future__ import annotations

from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
import sqlite3
import time
from types import MethodType

import pytest

from m3m3.campaign.shadow_decision_runtime_v1 import (
    ShadowDecisionRuntimeV1, replay_shadow_decision_runtime_v1,
)
from m3m3.decision.shadow_decision_runtime_contract_v1 import (
    ShadowDecisionFailureCodeV1, ShadowDecisionRuntimeCrashV1,
    ShadowDecisionRuntimeErrorV1,
    ShadowDecisionRuntimePolicyV1, ShadowDecisionTriggerKindV1,
    ShadowDecisionTriggerV1, shadow_decision_evaluation_id_v1,
)
from m3m3.decision.signal_contract_v1 import canonical_digest
from m3m3.storage.signal_source_history_v1 import SignalSourceHistoryStoreV1
from m3m3.storage.shadow_decision_runtime_state_v1 import (
    ShadowDecisionRuntimeStateErrorV1, ShadowDecisionRuntimeStateStoreV1,
)
from test_shadow_decision_runtime_v1 import (
    HEAD, T3, TOKEN_A, _config, _contexts, _populate, _source_frontier, _trigger,
)


NOW = "2026-10-14T12:00:30Z"
FINGERPRINT = canonical_digest({"test": "B7a"})


def trigger(number=0, token="token", *, order=None):
    return ShadowDecisionTriggerV1.create(
        chain="solana", network="mainnet", token_address=token,
        trigger_kind=ShadowDecisionTriggerKindV1.SOURCE_UPDATE,
        trigger_identity=f"b7a-{token}-{number}", evaluated_at_utc=NOW,
        durable_order=number if order is None else order,
        source_digest=canonical_digest({"number": number}),
    )


def store(path, *, policy=None, **kwargs):
    return ShadowDecisionRuntimeStateStoreV1(
        path, policy_fingerprint=FINGERPRINT,
        runtime_policy=policy or ShadowDecisionRuntimePolicyV1(max_evaluations_per_cycle=100),
        **kwargs,
    )


def test_trigger_has_one_item_through_all_insertion_and_reopen_paths(tmp_path):
    """The sole INSERT uses (trigger, fixed DB policy) as evaluation identity.

    The SQL schema only makes evaluation_id unique. The supported writer also
    pins policy_fingerprint in database metadata and rejects changed payloads.
    """
    path = tmp_path / "state.sqlite"
    original = trigger()
    expected = shadow_decision_evaluation_id_v1(
        original, policy_fingerprint=FINGERPRINT,
    )
    for _ in range(2):
        with store(path) as state:
            for _ in range(3):
                assert state.admit_trigger(original, now_utc=NOW).evaluation_id == expected
            assert [(item.evaluation_id, item.trigger.trigger_id)
                    for item in state.all_items()] == [(expected, original.trigger_id)]
    with pytest.raises(ShadowDecisionRuntimeStateErrorV1, match="policy/schema"):
        ShadowDecisionRuntimeStateStoreV1(
            path, policy_fingerprint=canonical_digest({"different": "policy"}),
            runtime_policy=ShadowDecisionRuntimePolicyV1(),
        )


def old_admit_waiting(self, *, now_utc):
    """Verbatim algorithm from 31164bf, retained exclusively as a test oracle."""
    from m3m3.decision.signal_contract_v1 import canonical_utc

    now = canonical_utc(now_utc)
    admitted = 0
    active_global = self._active_global
    active_by_token = dict(self._active_by_token)
    self._connection.execute("BEGIN IMMEDIATE")
    try:
        rows = self._connection.execute(
            """SELECT i.evaluation_id,t.chain,t.network,t.token_address
               FROM shadow_decision_runtime_item_v1 i
               JOIN shadow_decision_trigger_v1 t USING(trigger_id)
               WHERE i.admission_state='WAITING'
               ORDER BY t.evaluated_at_utc,t.durable_order,t.trigger_kind,t.trigger_id"""
        ).fetchall()
        for row in rows:
            token_key = (row["chain"], row["network"], row["token_address"])
            if active_global >= self.runtime_policy.max_pending_global:
                break
            if active_by_token.get(token_key, 0) >= self.runtime_policy.max_pending_per_token:
                continue
            self._connection.execute(
                """UPDATE shadow_decision_runtime_item_v1
                   SET admission_state='ADMITTED',updated_at_utc=?
                   WHERE evaluation_id=? AND admission_state='WAITING'""",
                (now, row["evaluation_id"]),
            )
            admitted += 1
            active_global += 1
            active_by_token[token_key] = active_by_token.get(token_key, 0) + 1
        self._connection.execute("COMMIT")
    except BaseException:
        if self._connection.in_transaction:
            self._connection.execute("ROLLBACK")
        raise
    self._active_global = active_global
    self._active_by_token = active_by_token
    return admitted


def clock(cycle):
    return (datetime(2026, 10, 14, 12, 0, 30, tzinfo=timezone.utc)
            + timedelta(seconds=10 * cycle)).isoformat().replace("+00:00", "Z")


def runtime(root, history, *, old=False, strict=False, provider=_contexts, policy=None):
    result = ShadowDecisionRuntimeV1(
        root=root, config=_config(history, runtime_policy=policy or
                                 ShadowDecisionRuntimePolicyV1(max_evaluations_per_cycle=100),
                                 provider=provider),
        allow_test_root=True, now=lambda: T3, code_head=HEAD,
        canonical_publication=strict, sqlite_synchronous="OFF", sqlite_journal_mode="MEMORY",
    )
    if old:
        result.state.admit_waiting = MethodType(old_admit_waiting, result.state)
    return result


def queue_snapshot(state):
    # Every durable item field: timestamps, attempts, errors, retry times,
    # admission, pipeline stages, prepared content and ledger links included.
    return tuple(tuple(row) for row in state._connection.execute(
        "SELECT * FROM shadow_decision_runtime_item_v1 ORDER BY evaluation_id"
    ))


def snapshot(rt):
    return (
        tuple(tuple(row) for row in rt.ledger._connection.execute(
            "SELECT * FROM shadow_decision_ledger_v1 ORDER BY sequence")),
        queue_snapshot(rt.state), rt.state.cursors(), rt.state.publication_frontier(),
        rt.state.frontier_lifecycle(), rt.state.current_cycle(),
        rt.state._active_global, dict(rt.state._active_by_token),
    )


def assert_counts(state):
    actual = {(r[0], r[1], r[2]): r[3] for r in state._connection.execute(
        """SELECT t.chain,t.network,t.token_address,COUNT(*)
           FROM shadow_decision_runtime_item_v1 i JOIN shadow_decision_trigger_v1 t USING(trigger_id)
           WHERE admission_state='ADMITTED' AND state NOT IN ('FAILED','LEDGER_COMMITTED')
           GROUP BY t.chain,t.network,t.token_address"""
    )}
    assert state._active_by_token == actual
    assert state._active_global == sum(actual.values())


def close_frontier(rt, triggers):
    identities = tuple(sorted(t.trigger_id for t in triggers))
    rt.state.close_publication_frontier(
        trigger_ids=identities, identity_digest=canonical_digest({"identities": identities}),
        producer_closed_at_utc=T3,
    )


def assert_replay(rt, root):
    assert replay_shadow_decision_runtime_v1(
        rt, replay_root=root, allow_test_root=True,
    )["status"] == "MATCH"


def run_pair(tmp_path, triggers, *, strict, retry=False):
    retry_target = max(triggers, key=lambda t: (
        t.evaluated_at_utc, t.durable_order, t.trigger_kind.value, t.trigger_id,
    )).trigger_id
    with ExitStack() as stack:
        history = stack.enter_context(SignalSourceHistoryStoreV1(tmp_path / "history.sqlite"))
        # Real materialization, fusion, decisions and risk; no pipeline stubs.
        for token in sorted({t.token_address for t in triggers}):
            _populate(history, token)
        pair = []
        for old in (True, False):
            seen = set()

            def provider(t, seen=seen):
                if retry and t.trigger_id == retry_target and not seen:
                    seen.add(t.trigger_id)
                    raise ShadowDecisionRuntimeErrorV1(
                        ShadowDecisionFailureCodeV1.MISSING_SOURCE, transient=True,
                    )
                return _contexts(t)

            rt = stack.enter_context(runtime(tmp_path / str(old), history, old=old,
                                             strict=strict, provider=provider))
            for t in triggers:
                rt.admit(t)
            if strict:
                close_frontier(rt, triggers)
            pair.append(rt)
        assert snapshot(pair[0]) == snapshot(pair[1])
        for cycle in range(len(triggers) + 2):
            for rt in pair:
                rt.process_cycle(now_utc=clock(cycle), record_telemetry=False)
                assert_counts(rt.state)
            assert snapshot(pair[0]) == snapshot(pair[1]), cycle
            if pair[0].state.pending_count() == 0:
                break
        else:
            pytest.fail("queue did not drain")
        assert pair[1].ledger.entries_total == len(triggers)
        for i, rt in enumerate(pair):
            assert_replay(rt, tmp_path / f"replay-{i}")


def test_t1_real_normal_runtime_cycle_parity_and_replay(tmp_path):
    # 1066 evaluations exceed both 1000 global and 25 per token, batch=100.
    triggers = tuple(_trigger(f"token-{token:02}", order=depth * 41 + token)
                     for depth in range(26) for token in range(41))
    run_pair(tmp_path, triggers, strict=False)


@pytest.mark.parametrize("count", [24, 25, 26])
def test_t2_per_token_boundary_cycle_parity(tmp_path, count):
    run_pair(tmp_path, tuple(_trigger(order=i) for i in range(count)), strict=True)


@pytest.mark.parametrize("count", [999, 1000, 1001])
def test_t2_global_boundary_cycle_parity(tmp_path, count):
    triggers = tuple(_trigger(f"token-{i % 41:02}", order=i) for i in range(count))
    run_pair(tmp_path, triggers, strict=True)


def test_t2_saturated_prefix_thousands_of_waiting_and_ties(tmp_path):
    # The whole early prefix belongs to one saturated token. Equal evaluation
    # times/orders across tokens exercise both remaining canonical tie breaks.
    triggers = tuple(_trigger(order=i) for i in range(2026)) + tuple(
        _trigger(f"token-{i}", order=3000) for i in range(8)
    )
    run_pair(tmp_path, triggers, strict=True)


def test_t2_blocked_prefix_rebalances_and_retries(tmp_path):
    triggers = tuple(_trigger(order=i) for i in range(26, 52)) + tuple(
        _trigger(order=i) for i in range(26)
    )
    run_pair(tmp_path, triggers, strict=True, retry=True)


@pytest.mark.parametrize("point, arrivals, expected", [
    ("BEFORE_MATERIALIZATION", 1, 26),
    ("AFTER_LEDGER_APPEND", 2, 27),
])
def test_t3_t4_crash_on_second_item_then_new_arrivals(tmp_path, point, arrivals, expected):
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite") as history:
        _populate(history, TOKEN_A)
        pair = []
        for old in (True, False):
            root = tmp_path / str(old)
            rt = runtime(root, history, old=old, strict=True)
            initial = tuple(_trigger(order=i) for i in range(26))
            for t in initial:
                rt.admit(t)
            close_frontier(rt, initial)
            original = rt._process_item
            count = 0

            def crash_second(item, *, now_utc, crash_point):
                nonlocal count
                count += 1
                return original(item, now_utc=now_utc,
                                crash_point=point if count == 2 else None)

            rt._process_item = crash_second
            with pytest.raises(ShadowDecisionRuntimeCrashV1):
                rt.process_cycle(now_utc=clock(0), record_telemetry=False)
            rt.close()
            # Source arrivals exist before reopening; ingestion precedes the
            # first waiting admission, exactly as in the real runtime.
            visible = initial + tuple(_trigger(order=26 + i) for i in range(arrivals))

            class Source:
                def __call__(self):
                    return visible

                def publication_frontier(self):
                    return _source_frontier(visible, generation=2)

            source = Source()
            restarted = runtime(root, history, old=old, strict=True)
            restarted.trigger_source = source
            restarted.process_cycle(now_utc=clock(1), record_telemetry=False)
            assert restarted.ledger.entries_total == expected
            assert len({e.content.evaluation_id for e in restarted.ledger.entries()}) == expected
            pair.append(restarted)
        try:
            assert snapshot(pair[0]) == snapshot(pair[1])
            for rt in pair:
                rt.process_cycle(now_utc=clock(2), record_telemetry=False)
                assert_counts(rt.state)
            assert snapshot(pair[0]) == snapshot(pair[1])
            for i, rt in enumerate(pair):
                assert_replay(rt, tmp_path / f"replay-{i}")
        finally:
            for rt in pair:
                rt.close()


def fail(state, item, now=NOW):
    state.fail(item.evaluation_id, code=ShadowDecisionFailureCodeV1.DECISION_ERROR, now_utc=now)


def small_store(path, *, global_limit=2, token_limit=2):
    return store(path, policy=ShadowDecisionRuntimePolicyV1(
        max_pending_global=global_limit, max_pending_per_token=token_limit,
        max_evaluations_per_cycle=100,
    ), synchronous="OFF", journal_mode="MEMORY")


def test_token_full_does_not_admit_26th(tmp_path):
    with store(tmp_path / "state.sqlite", synchronous="OFF", journal_mode="MEMORY") as state:
        for i in range(26):
            state.admit_trigger(trigger(i), now_utc=NOW)
        assert state.admit_waiting(now_utc=NOW) == 0
        assert state._active_global == 25
        assert_counts(state)


def test_global_full_does_not_admit_1001st(tmp_path):
    with store(tmp_path / "state.sqlite", synchronous="OFF", journal_mode="MEMORY") as state:
        for i in range(1001):
            state.admit_trigger(trigger(i, f"token-{i}"), now_utc=NOW)
        assert state.admit_waiting(now_utc=NOW) == 0
        assert state._active_global == 1000
        assert_counts(state)


def test_head_reactivated_at_original_priority_on_failure(tmp_path):
    with small_store(tmp_path / "state.sqlite", global_limit=2, token_limit=1) as state:
        active_a = state.admit_trigger(trigger(20, "a"), now_utc=NOW)
        active_b = state.admit_trigger(trigger(21, "b"), now_utc=NOW)
        early_a = state.admit_trigger(trigger(1, "a"), now_utc=NOW)
        late_b = state.admit_trigger(trigger(2, "b"), now_utc=NOW)
        assert state.admit_waiting(now_utc=NOW) == 0
        fail(state, active_b)
        fail(state, active_a)
        assert state.admit_waiting(now_utc=clock(1)) == 2
        assert state.get_item(early_a.evaluation_id).admission_state.value == "ADMITTED"
        assert state.get_item(late_b.evaluation_id).admission_state.value == "ADMITTED"
        assert_counts(state)


def test_final_trigger_id_tiebreak_preserved(tmp_path):
    with small_store(tmp_path / "state.sqlite", global_limit=1, token_limit=1) as state:
        active = state.admit_trigger(trigger(100, "full"), now_utc=NOW)
        tied = sorted((trigger(i, f"token-{i}", order=0) for i in range(8)),
                      key=lambda t: t.trigger_id)
        items = [state.admit_trigger(t, now_utc=NOW) for t in reversed(tied)]
        state.admit_waiting(now_utc=NOW)
        fail(state, active)
        assert state.admit_waiting(now_utc=clock(1)) == 1
        admitted = [state.get_item(item.evaluation_id).trigger.trigger_id for item in items
                    if state.get_item(item.evaluation_id).admission_state.value == "ADMITTED"]
        assert admitted == [tied[0].trigger_id]


def test_rebalance_invalidates_preexisting_view(tmp_path):
    with small_store(tmp_path / "state.sqlite") as state:
        late = [state.admit_trigger(trigger(i), now_utc=NOW) for i in (3, 4)]
        early = [state.admit_trigger(trigger(i), now_utc=NOW) for i in (1, 2)]
        assert state.admit_waiting(now_utc=NOW) == 0
        state.rebalance_canonical_drain_admission(now_utc=clock(1))
        for item in early:
            fail(state, item)
        assert state.admit_waiting(now_utc=clock(2)) == 2
        assert all(state.get_item(item.evaluation_id).admission_state.value == "ADMITTED"
                   for item in late)
        assert_counts(state)


def test_new_trigger_invalidates_preexisting_view(tmp_path):
    with small_store(tmp_path / "state.sqlite", global_limit=1, token_limit=1) as state:
        active = state.admit_trigger(trigger(3), now_utc=NOW)
        state.admit_waiting(now_utc=NOW)  # valid empty view
        waiting = state.admit_trigger(trigger(1), now_utc=NOW)
        fail(state, active)
        assert state.admit_waiting(now_utc=clock(1)) == 1
        assert state.get_item(waiting.evaluation_id).admission_state.value == "ADMITTED"


def prepare_item(state, item, *, now, allow_failed_recovery=False):
    content = {"evaluation_id": item.evaluation_id}
    digest = canonical_digest(content)
    return state.prepare_ledger(
        item.evaluation_id, ledger_entry_id=digest, content=content,
        content_digest=digest, now_utc=now, allow_failed_recovery=allow_failed_recovery,
    )


@pytest.mark.parametrize("remove_head", ["prepare_ledger", "fail"])
def test_waiting_view_refill_after_removing_head(tmp_path, remove_head):
    with (
        small_store(tmp_path / "oracle.sqlite", global_limit=3, token_limit=2) as oracle,
        small_store(tmp_path / "state.sqlite", global_limit=3, token_limit=2) as state,
    ):
        oracle.admit_waiting = MethodType(old_admit_waiting, oracle)
        results = []
        for queue in (oracle, state):
            active_a, _, active_c = [
                queue.admit_trigger(trigger(i, token), now_utc=NOW)
                for i, token in ((10, "a"), (11, "a"), (12, "c"))
            ]
            head, next_b, *_ = [
                queue.admit_trigger(trigger(i, token), now_utc=NOW)
                for i, token in ((1, "b"), (2, "b"), (3, "c"), (4, "a"))
            ]
            assert head.state.value == "PENDING"
            assert head.admission_state.value == "WAITING"
            initial_admissions = queue.admit_waiting(now_utc=clock(1))
            assert initial_admissions == 0
            fail(queue, active_a, now=clock(2))
            fail(queue, active_c, now=clock(2))

            # The first refill cached token b's head while the global budget was full.
            if remove_head == "prepare_ledger":
                prepared = prepare_item(queue, head, now=clock(3))
                assert prepared.admission_state.value == "ADMITTED"
            else:
                fail(queue, head, now=clock(3))
                assert queue.get_item(head.evaluation_id).admission_state.value == "FAILED"

            admitted = queue.admit_waiting(now_utc=clock(4))
            assert queue.get_item(next_b.evaluation_id).admission_state.value == "ADMITTED"
            results.append((admitted, queue_snapshot(queue), queue._active_global,
                            dict(queue._active_by_token)))
        assert results[0] == results[1]


def test_prepare_waiting_item_updates_active_counts(tmp_path):
    with small_store(tmp_path / "state.sqlite", global_limit=2, token_limit=1) as state:
        state.admit_trigger(trigger(1, "a"), now_utc=NOW)
        active = state.admit_trigger(trigger(2, "b"), now_utc=NOW)
        waiting = state.admit_trigger(trigger(3, "c"), now_utc=NOW)
        fail(state, active, now=clock(1))
        prepare_item(state, waiting, now=clock(2))
        assert_counts(state)


def test_prepare_and_link_waiting_item_matches_rebuilt_counts(tmp_path):
    path = tmp_path / "state.sqlite"
    with small_store(path, global_limit=1, token_limit=1) as state:
        state.admit_trigger(trigger(1, "a"), now_utc=NOW)
        waiting = state.admit_trigger(trigger(2, "b"), now_utc=NOW)
        assert waiting.admission_state.value == "WAITING"
        prepared = prepare_item(state, waiting, now=clock(1))
        assert prepared.state.value == "LEDGER_PENDING"
        assert prepared.admission_state.value == "ADMITTED"
        state.link_ledger(
            prepared.evaluation_id, ledger_entry_id=prepared.expected_ledger_entry_id,
            content_digest=prepared.expected_content_digest, now_utc=clock(2),
        )
        assert state.get_item(waiting.evaluation_id).state.value == "LEDGER_COMMITTED"
        counts = state._active_global, dict(state._active_by_token)

    with small_store(path, global_limit=1, token_limit=1) as reopened:
        assert counts == (reopened._active_global, reopened._active_by_token)
        assert counts == (1, {("solana", "mainnet", "a"): 1})


def test_prepare_failed_item_restores_active_counts(tmp_path):
    with small_store(tmp_path / "state.sqlite", global_limit=1, token_limit=1) as state:
        item = state.admit_trigger(trigger(1), now_utc=NOW)
        prepared = prepare_item(state, item, now=clock(1))
        fail(state, prepared, now=clock(2))
        assert state.get_item(item.evaluation_id).state.value == "FAILED"
        state.admit_trigger(trigger(2), now_utc=clock(3))
        assert state._active_global == 1

        recovered = prepare_item(state, item, now=clock(4), allow_failed_recovery=True)
        assert recovered.state.value == "LEDGER_PENDING"
        assert recovered.admission_state.value == "ADMITTED"
        assert state._active_global == 2
        assert_counts(state)


def test_prepare_admitted_item_preserves_active_counts(tmp_path):
    with small_store(tmp_path / "state.sqlite", global_limit=1, token_limit=1) as state:
        item = state.admit_trigger(trigger(1), now_utc=NOW)
        assert item.admission_state.value == "ADMITTED"
        counts = state._active_global, dict(state._active_by_token)

        for cycle in (1, 2):
            prepared = prepare_item(state, item, now=clock(cycle))
            assert prepared.state.value == "LEDGER_PENDING"
            assert prepared.admission_state.value == "ADMITTED"
            assert (state._active_global, state._active_by_token) == counts


def test_zero_row_update_rolls_back_whole_refill_and_invalidates(tmp_path):
    with small_store(tmp_path / "state.sqlite") as state:
        active = [state.admit_trigger(trigger(i), now_utc=NOW) for i in (10, 11)]
        waiting = [state.admit_trigger(trigger(i), now_utc=NOW) for i in (1, 2)]
        state.admit_waiting(now_utc=NOW)
        for item in active:
            fail(state, item)
        before = queue_snapshot(state)
        counts = state._active_global, dict(state._active_by_token)
        # A real SQLite UPDATE returning rowcount=0, after one successful UPDATE
        # in the same refill transaction. No fake cursor/rowcount mock.
        state._connection.execute(
            f"""CREATE TEMP TRIGGER ignore_one BEFORE UPDATE OF admission_state
                ON shadow_decision_runtime_item_v1
                WHEN NEW.evaluation_id='{waiting[1].evaluation_id}'
                AND NEW.admission_state='ADMITTED'
                BEGIN SELECT RAISE(IGNORE); END"""
        )
        with pytest.raises(ShadowDecisionRuntimeStateErrorV1, match="exactly one"):
            state.admit_waiting(now_utc=clock(1))
        assert queue_snapshot(state) == before
        assert (state._active_global, state._active_by_token) == counts
        assert state._waiting_by_token is None
        state._connection.execute("DROP TRIGGER ignore_one")
        assert state.admit_waiting(now_utc=clock(2)) == 2
        assert_counts(state)


class WaitingReadMeter:
    """Count materialized WAITING rows, not query-plan estimates."""

    def __init__(self, state):
        self.reads = self.rows = 0
        self.current = False
        self.connection = state._connection
        self.connection.set_trace_callback(self.trace)
        self.connection.row_factory = self.row

    def trace(self, sql):
        normalized = " ".join(sql.upper().split())
        self.current = (normalized.startswith("SELECT I.EVALUATION_ID,T.CHAIN,T.NETWORK,T.TOKEN_ADDRESS")
                        and "WHERE I.ADMISSION_STATE='WAITING'" in normalized)
        self.reads += int(self.current)

    def row(self, cursor, values):
        self.rows += int(self.current)
        return sqlite3.Row(cursor, values)


def test_each_process_cycle_rebuilds_view_once(tmp_path):
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite") as history:
        with runtime(tmp_path / "runtime", history) as rt:
            meter = WaitingReadMeter(rt.state)
            for i in range(3):
                rt.process_cycle(now_utc=clock(i), record_telemetry=False)
                assert meter.reads == i + 1


@pytest.mark.parametrize("point", [
    "BEFORE_MATERIALIZATION", "AFTER_MATERIALIZATION", "AFTER_FUSION", "AFTER_DECISION",
    "AFTER_RISK_EVALUATION", "AFTER_LEDGER_PREPARE", "AFTER_LEDGER_APPEND",
    "BEFORE_MARK_COMMITTED", "AFTER_LINK_BEFORE_COMMIT", "AFTER_LINK", "AFTER_REFILL",
])
def test_t5_crash_each_durable_boundary_counts_frontier_and_replay(tmp_path, point):
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite") as history:
        _populate(history, TOKEN_A)
        triggers = tuple(_trigger(order=i) for i in range(27))
        pair = []
        for old in (True, False):
            root = tmp_path / str(old)
            rt = runtime(root, history, old=old, strict=True)
            for t in triggers:
                rt.admit(t)
            close_frontier(rt, triggers)
            original_link = rt.state.link_ledger
            original_refill = rt.state.admit_waiting
            calls = 0

            def link_then_crash(*args, **kwargs):
                original_link(*args, **kwargs)
                raise ShadowDecisionRuntimeCrashV1(point)

            def refill_then_crash(*args, **kwargs):
                nonlocal calls
                result = original_refill(*args, **kwargs)
                calls += 1
                if calls == 2:
                    raise ShadowDecisionRuntimeCrashV1(point)
                return result

            if point == "AFTER_LINK":
                rt.state.link_ledger = link_then_crash
            elif point == "AFTER_REFILL":
                rt.state.admit_waiting = refill_then_crash
            with pytest.raises(ShadowDecisionRuntimeCrashV1):
                rt.process_cycle(now_utc=clock(0), record_telemetry=False,
                                 crash_point=point if point not in {"AFTER_LINK", "AFTER_REFILL"} else None)
            # Every durable frontier must refer to an actual ledger append.
            ledger_ids = {e.ledger_entry_id for e in rt.ledger.entries()}
            assert all(c["ledger_entry_id"] in ledger_ids for c in rt.state.cursors())
            rt.close()
            restarted = runtime(root, history, old=old, strict=True)
            assert_counts(restarted.state)
            pair.append(restarted)
        try:
            assert snapshot(pair[0]) == snapshot(pair[1])
            for cycle in range(1, 4):
                for rt in pair:
                    rt.process_cycle(now_utc=clock(cycle), record_telemetry=False)
                    assert_counts(rt.state)
                assert snapshot(pair[0]) == snapshot(pair[1])
                if pair[0].state.pending_count() == 0:
                    break
            assert pair[0].ledger.entries_total == 27
            assert len({e.content.evaluation_id for e in pair[0].ledger.entries()}) == 27
            # Same work without a crash reconstructs the same final counters
            # and canonical frontier (timestamps legitimately differ).
            with runtime(tmp_path / "no-crash", history, strict=True) as clean:
                for t in triggers:
                    clean.admit(t)
                close_frontier(clean, triggers)
                for cycle in range(3):
                    clean.process_cycle(now_utc=clock(cycle), record_telemetry=False)
                assert clean.state._active_by_token == pair[0].state._active_by_token == {}
                assert clean.state._active_global == pair[0].state._active_global == 0
                assert clean.state.cursors() == pair[0].state.cursors()
                assert [e.content.to_dict() for e in clean.ledger.entries()] == [
                    e.content.to_dict() for e in pair[0].ledger.entries()]
            for i, rt in enumerate(pair):
                assert_replay(rt, tmp_path / f"replay-{i}")
        finally:
            for rt in pair:
                rt.close()


def test_t2_failed_revived_by_prepare_ledger(tmp_path):
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite") as history:
        _populate(history, TOKEN_A)
        with ExitStack() as stack:
            pair = []
            for old in (True, False):
                rt = stack.enter_context(runtime(tmp_path / str(old), history, old=old, strict=True))
                triggers = tuple(_trigger(order=i) for i in range(27))
                for t in triggers:
                    rt.admit(t)
                close_frontier(rt, triggers)
                with pytest.raises(ShadowDecisionRuntimeCrashV1):
                    rt.process_cycle(now_utc=clock(0), record_telemetry=False,
                                     crash_point="AFTER_LEDGER_PREPARE")
                item = rt.state.ledger_pending_items()[0]
                content = rt.state.prepared_content(item.evaluation_id)
                fail(rt.state, item)
                rt.state.admit_waiting(now_utc=clock(0))
                rt.state.prepare_ledger(
                    item.evaluation_id, ledger_entry_id=item.expected_ledger_entry_id,
                    content=content, content_digest=item.expected_content_digest,
                    now_utc=clock(1), allow_failed_recovery=True,
                )
                assert_counts(rt.state)  # a revived FAILED may exceed admission budget
                pair.append(rt)
            assert snapshot(pair[0]) == snapshot(pair[1])
            for cycle in range(2, 5):
                for rt in pair:
                    rt.process_cycle(now_utc=clock(cycle), record_telemetry=False)
                    assert_counts(rt.state)
                assert snapshot(pair[0]) == snapshot(pair[1])
            for i, rt in enumerate(pair):
                assert_replay(rt, tmp_path / f"replay-{i}")


def seed_scaling_queue(state, waiting):
    """Valid durable inputs, bulk inserted so fixture cost is not timed."""
    for token in range(40):
        for depth in range(25):
            state.admit_trigger(trigger(depth, f"token-{token:02}"), now_utc=NOW)
    generation = state._connection.execute(
        "SELECT runtime_generation FROM shadow_decision_runtime_meta_v1"
    ).fetchone()[0]
    state._connection.execute("BEGIN IMMEDIATE")
    try:
        for start in range(0, waiting, 5000):
            triggers = [trigger(i + 25, "token-00")
                        for i in range(start, min(start + 5000, waiting))]
            state._connection.executemany(
                """INSERT INTO shadow_decision_trigger_v1 VALUES(?,?,?,?,?,?,?,?,?,?)""",
                [(t.trigger_id, state._trigger_json(t), t.chain, t.network, t.token_address,
                  t.evaluated_at_utc, t.durable_order, t.trigger_kind.value, t.source_digest, NOW)
                 for t in triggers],
            )
            state._connection.executemany(
                """INSERT INTO shadow_decision_runtime_item_v1(
                       evaluation_id,trigger_id,policy_fingerprint,state,admission_state,
                       attempt_count,generation,created_at_utc,updated_at_utc
                   ) VALUES(?,?,?,'PENDING','WAITING',0,?,?,?)""",
                [(shadow_decision_evaluation_id_v1(t, policy_fingerprint=FINGERPRINT),
                  t.trigger_id, FINGERPRINT, generation, NOW, NOW) for t in triggers],
            )
        state._connection.execute("COMMIT")
    except BaseException:
        state._connection.execute("ROLLBACK")
        raise
    state._rebuild_active_counts()


@pytest.mark.slow
@pytest.mark.skipif(os.environ.get("M3M3_B7A_SCALING") != "1",
                    reason="B7a scaling is opt-in: M3M3_B7A_SCALING=1")
@pytest.mark.parametrize("waiting", [3300, 33000, 330000])
def test_t7_scaling_one_full_read_per_cycle(tmp_path, waiting):
    seed_path = tmp_path / "seed.sqlite"
    with store(seed_path, synchronous="OFF", journal_mode="MEMORY") as seed:
        seed_scaling_queue(seed, waiting)
    results = []
    final_states = []
    for old in (True, False):
        path = tmp_path / f"{old}.sqlite"
        # SQLite backup keeps both algorithms on exactly the same durable data.
        with sqlite3.connect(seed_path) as source, sqlite3.connect(path) as dest:
            source.backup(dest)
        with store(path, synchronous="OFF", journal_mode="MEMORY") as state:
            # Same controlled cache budget for both algorithms. At 330k the
            # fixture is ~500 MiB; a default 2 MiB SQLite cache turns random
            # trigger joins into a disk benchmark lasting hours on this host.
            # This affects only temporary benchmark DBs, never runtime defaults.
            state._connection.execute("PRAGMA cache_size=-1048576")
            state._connection.execute("PRAGMA temp_store=MEMORY")
            if old:
                state.admit_waiting = MethodType(old_admit_waiting, state)
            meter = WaitingReadMeter(state)
            elapsed = 0.0
            for cycle in range(2):
                state.invalidate_waiting_view()
                reads_before, rows_before = meter.reads, meter.rows
                started = time.perf_counter()
                assert state.admit_waiting(now_utc=clock(cycle)) == 0
                elapsed = time.perf_counter() - started
                for _ in range(100):
                    # The admission work of one real completed item: release
                    # one slot, then persist its replacement immediately.
                    evaluation_id = state._connection.execute(
                        """SELECT i.evaluation_id FROM shadow_decision_runtime_item_v1 i
                           JOIN shadow_decision_trigger_v1 t USING(trigger_id)
                           WHERE i.admission_state='ADMITTED' AND t.token_address='token-00'
                           ORDER BY t.durable_order LIMIT 1"""
                    ).fetchone()[0]
                    state.fail(evaluation_id, code=ShadowDecisionFailureCodeV1.DECISION_ERROR,
                               now_utc=clock(cycle))
                    started = time.perf_counter()
                    assert state.admit_waiting(now_utc=clock(cycle)) == 1
                    elapsed += time.perf_counter() - started
                reads, rows = meter.reads - reads_before, meter.rows - rows_before
                assert reads == (101 if old else 1)
                assert rows == (101 * (waiting - 100 * cycle) - 4950
                                if old else waiting - 100 * cycle)
                results.append(dict(algorithm="old" if old else "view", waiting=waiting,
                                    cycle=cycle + 1, reads=reads, rows=rows,
                                    admit_waiting_seconds=round(elapsed, 6)))
                assert_counts(state)
            digest = hashlib.sha256()
            for row in state._connection.execute(
                "SELECT * FROM shadow_decision_runtime_item_v1 ORDER BY evaluation_id"
            ):
                digest.update(json.dumps(tuple(row), separators=(",", ":")).encode())
                digest.update(b"\n")
            final_states.append(digest.hexdigest())
    assert final_states[0] == final_states[1]
    print("B7A_SCALING=" + json.dumps(results, sort_keys=True))
