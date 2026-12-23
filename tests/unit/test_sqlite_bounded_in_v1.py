"""Bounded ``IN (...)`` lookups must never exceed SQLITE_LIMIT_VARIABLE_NUMBER."""
from __future__ import annotations

import sqlite3

import pytest

from m3m3.decision.shadow_decision_runtime_contract_v1 import (
    ShadowDecisionRuntimePolicyV1,
    ShadowDecisionTriggerKindV1,
    ShadowDecisionTriggerV1,
)
from m3m3.decision.signal_contract_v1 import canonical_digest
from m3m3.storage import sqlite_bounded_v1
from m3m3.storage.shadow_decision_runtime_state_v1 import (
    ShadowDecisionRuntimeStateStoreV1,
)
from m3m3.storage.sqlite_bounded_v1 import (
    SQLITE_IN_CHUNK_SIZE_V1,
    bounded_chunks_v1,
    placeholders_v1,
)

T0 = "2026-10-14T12:00:00Z"
T3 = "2026-10-14T12:00:30Z"
TOKEN = "So11111111111111111111111111111111111111112"
# Larger than the lowered variable limit, smaller than anything slow.
LOWERED_LIMIT = SQLITE_IN_CHUNK_SIZE_V1 + 100
TRIGGER_COUNT = 3 * SQLITE_IN_CHUNK_SIZE_V1 + 37


def test_chunks_empty_input_yields_nothing():
    assert list(bounded_chunks_v1(())) == []


def test_chunks_exact_multiple_has_no_trailing_empty_chunk():
    chunks = list(bounded_chunks_v1(tuple(range(9)), 3))
    assert chunks == [(0, 1, 2), (3, 4, 5), (6, 7, 8)]


def test_chunks_preserve_order_and_remainder_and_are_deterministic():
    values = tuple(f"id-{number:04d}" for number in range(1003))
    first = list(bounded_chunks_v1(values, 500))
    assert [len(chunk) for chunk in first] == [500, 500, 3]
    assert tuple(item for chunk in first for item in chunk) == values
    assert first == list(bounded_chunks_v1(list(values), 500))


def test_default_chunk_size_is_conservative_and_read_at_call_time(monkeypatch):
    assert SQLITE_IN_CHUNK_SIZE_V1 <= 500
    assert [len(c) for c in bounded_chunks_v1(range(501))] == [
        SQLITE_IN_CHUNK_SIZE_V1, 501 - SQLITE_IN_CHUNK_SIZE_V1,
    ]
    monkeypatch.setattr(sqlite_bounded_v1, "SQLITE_IN_CHUNK_SIZE_V1", 4)
    assert [len(c) for c in bounded_chunks_v1(range(9))] == [4, 4, 1]


@pytest.mark.parametrize("size", [0, -1, True, 1.5, "3"])
def test_invalid_chunk_size_is_rejected(size):
    with pytest.raises(ValueError):
        list(bounded_chunks_v1((1, 2), size))


def test_placeholders():
    assert placeholders_v1(1) == "?"
    assert placeholders_v1(3) == "?,?,?"
    with pytest.raises(ValueError):
        placeholders_v1(0)


def test_sqlite_limit_seam_is_available():
    connection = sqlite3.connect(":memory:")
    connection.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 5)
    with pytest.raises(sqlite3.OperationalError, match="too many SQL variables"):
        connection.execute("SELECT 1 WHERE 1 IN (" + ",".join("?" * 6) + ")", range(6))


def _triggers(count):
    return tuple(
        ShadowDecisionTriggerV1.create(
            chain="solana", network="mainnet", token_address=TOKEN,
            trigger_kind=ShadowDecisionTriggerKindV1.SOURCE_UPDATE,
            trigger_identity=f"bounded-in-{number}", evaluated_at_utc=T0,
            durable_order=number,
            source_digest=canonical_digest({"trigger": number}),
            token_symbol="TOKEN",
        ) for number in range(1, count + 1)
    )


def _store(path):
    return ShadowDecisionRuntimeStateStoreV1(
        path, policy_fingerprint=canonical_digest({"test": "bounded-in"}),
        runtime_policy=ShadowDecisionRuntimePolicyV1(),
        synchronous="OFF", journal_mode="MEMORY",
    )


def _frontier_args(triggers, *, generation=1):
    ordered = sorted(triggers, key=lambda t: (
        t.evaluated_at_utc, t.durable_order, t.trigger_kind.value, t.trigger_id))
    identities = tuple(sorted(t.trigger_id for t in ordered))
    top = ordered[-1]
    return dict(
        source_generation=generation, trigger_ids=identities,
        durable_trigger_count=len(identities),
        identity_digest=canonical_digest({"identities": identities}),
        max_evaluated_at_utc=top.evaluated_at_utc,
        max_durable_order=top.durable_order,
        max_trigger_kind=top.trigger_kind.value, max_trigger_id=top.trigger_id,
        producer_closed_at_utc=T3,
        source_triggers={t.trigger_id: t for t in triggers},
        observed_at_utc=T3,
    )


def _lifecycle_rows(store):
    return [
        {k: v for k, v in row.items() if not k.endswith("_at_utc")}
        for row in store.frontier_lifecycle()
    ]


@pytest.fixture(scope="module")
def triggers():
    return _triggers(TRIGGER_COUNT)


def _filled_store(path, triggers, *, skip=()):
    store = _store(path)
    for trigger in triggers:
        if trigger.trigger_id not in skip:
            store.admit_trigger(trigger, now_utc=T0)
    return store


def test_validate_frontier_readiness_is_independent_of_variable_limit(
        tmp_path, triggers):
    args = _frontier_args(triggers)
    with _filled_store(tmp_path / "plain.sqlite3", triggers) as plain:
        expected = plain.validate_frontier_readiness(**args)
        expected_lifecycle = _lifecycle_rows(plain)
    assert expected.ready and len(expected.trigger_ids) == TRIGGER_COUNT
    with _filled_store(tmp_path / "limited.sqlite3", triggers) as limited:
        limited._connection.setlimit(
            sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, LOWERED_LIMIT)
        assert limited.validate_frontier_readiness(**args) == expected
        assert _lifecycle_rows(limited) == expected_lifecycle


def test_validate_frontier_readiness_missing_ids_identical_under_limit(
        tmp_path, triggers):
    absent = {triggers[5].trigger_id, triggers[-1].trigger_id,
              triggers[SQLITE_IN_CHUNK_SIZE_V1].trigger_id}
    args = _frontier_args(triggers)
    with _filled_store(tmp_path / "plain.sqlite3", triggers, skip=absent) as plain:
        expected = plain.validate_frontier_readiness(**args)
    assert not expected.ready
    assert set(expected.missing_trigger_ids) == absent
    with _filled_store(tmp_path / "limited.sqlite3", triggers, skip=absent) as limited:
        limited._connection.setlimit(
            sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, LOWERED_LIMIT)
        assert limited.validate_frontier_readiness(**args) == expected


def test_deadline_during_frontier_close_rolls_back_partial_membership(tmp_path):
    sample = _triggers(3)
    with _filled_store(tmp_path / "runtime.sqlite3", sample) as store:
        args = _frontier_args(sample)
        assert store.validate_frontier_readiness(**args, should_yield=lambda: True) is None
        readiness = store.validate_frontier_readiness(**args)
        checks = iter((False, False, True))
        assert store.close_ready_publication_frontier(
            readiness, observed_at_utc=T3, should_yield=lambda: next(checks),
        ) is None
        assert store._connection.execute(
            "SELECT COUNT(*) FROM shadow_decision_publication_closed_trigger_v1"
        ).fetchone()[0] == 0
        closed = store.close_ready_publication_frontier(readiness, observed_at_utc=T3)
        assert tuple(closed["trigger_ids"]) == args["trigger_ids"]


def test_close_publication_frontier_and_prefix_lookup_under_limit(
        tmp_path, triggers):
    identities = tuple(sorted(t.trigger_id for t in triggers))
    digest = canonical_digest({"identities": identities})
    results = []
    for name, limit in (("plain", None), ("limited", LOWERED_LIMIT)):
        with _filled_store(tmp_path / f"{name}.sqlite3", triggers) as store:
            if limit is not None:
                store._connection.setlimit(
                    sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, limit)
            frontier = store.close_publication_frontier(
                trigger_ids=identities, identity_digest=digest,
                producer_closed_at_utc=T3)
            entries = store.committed_entries_for_triggers(identities)
            results.append((frontier, entries))
    assert results[0] == results[1]
    assert results[0][0]["durable_trigger_count"] == TRIGGER_COUNT
    assert results[0][1] == ()


def test_committed_entries_for_triggers_unions_across_chunks(tmp_path, triggers):
    with _filled_store(tmp_path / "s.sqlite3", triggers) as store:
        store._connection.setlimit(
            sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, LOWERED_LIMIT)
        wanted = [triggers[0], triggers[SQLITE_IN_CHUNK_SIZE_V1 + 1], triggers[-1]]
        for position, trigger in enumerate(wanted):
            store._connection.execute(
                """UPDATE shadow_decision_runtime_item_v1
                      SET state='LEDGER_COMMITTED',ledger_entry_id=?
                    WHERE trigger_id=?""",
                (f"entry-{position}", trigger.trigger_id))
        assert store.committed_entries_for_triggers(
            tuple(t.trigger_id for t in triggers)
        ) == ("entry-0", "entry-1", "entry-2")
