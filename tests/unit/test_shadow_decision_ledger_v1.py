from __future__ import annotations

from dataclasses import replace
import json
import sqlite3
import threading

import pytest

from m3m3.decision.shadow_decision_ledger_contract_v1 import (
    SHADOW_DECISION_LEDGER_SCHEMA_V1, ShadowDecisionLedgerContentV1,
    ShadowDecisionLedgerContradictionCodeV1, ShadowDecisionLedgerContradictionV1,
    ShadowDecisionLedgerEntryV1, ShadowDecisionLedgerVerificationStatusV1,
)
from m3m3.decision.signal_contract_v1 import canonical_digest
from m3m3.storage.shadow_decision_ledger_v1 import (
    ShadowDecisionLedgerCorruptionV1, ShadowDecisionLedgerCrashInjectionV1,
    ShadowDecisionLedgerReaderV1, ShadowDecisionLedgerStoreV1,
    verify_shadow_decision_ledger_v1,
)


TOKEN = "So11111111111111111111111111111111111111112"
T0 = "2026-10-14T12:00:00Z"


def _sha(label: str) -> str:
    return canonical_digest({"fixture": label})


def _content(
    index: int = 1, *, analytical: str = "ENTER", risk: str = "ALLOW",
    evaluated_at: str = T0, parents: tuple[str, ...] = (),
) -> ShadowDecisionLedgerContentV1:
    evaluation = f"evaluation-{index}"
    decision_digest = _sha(f"decision-{index}")
    risk_digest = _sha(f"risk-{index}")
    entry_id = canonical_digest({
        "schema_version": SHADOW_DECISION_LEDGER_SCHEMA_V1,
        "evaluation_id": evaluation,
        "identity": {"chain": "solana", "network": "mainnet", "token_address": TOKEN},
        "decision_digest": decision_digest,
        "risk_decision_digest": risk_digest,
    })
    return ShadowDecisionLedgerContentV1(
        entry_id, "solana", "mainnet", TOKEN, evaluation, evaluated_at,
        _sha(f"materialization-{index}"), _sha(f"fusion-input-{index}"),
        _sha(f"fusion-{index}"), decision_digest, _sha(f"risk-input-{index}"),
        _sha(f"risk-policy-{index}"), risk_digest, analytical, risk, 0.8, 0.7,
        0.9, 1.0, ("EXECUTION_DISABLED",), (), (), ("ENTER_POLICY_SATISFIED",),
        (), (), (), "materializer/v1", "fusion/v1", "decision/v1", "risk/v1",
        {"source:market": "v1"}, {"adapter:market": "v1"}, parents,
    )


def _raw(path, sql, parameters=()):
    connection = sqlite3.connect(path)
    connection.execute("PRAGMA foreign_keys=OFF")
    connection.execute(sql, parameters)
    connection.commit()
    connection.close()


def test_contract_roundtrip_is_canonical_and_excludes_created_at_from_entry_identity():
    content = _content()
    first = ShadowDecisionLedgerEntryV1.seal(
        content, sequence=1, created_at_utc=T0, previous_entry_hash="0" * 64,
    )
    restored = ShadowDecisionLedgerEntryV1.from_dict(json.loads(first.to_json()))
    assert restored == first
    assert replace(first, created_at_utc="2026-10-14T12:01:00Z").calculated_entry_hash == first.entry_hash
    with pytest.raises(ValueError, match="finite"):
        replace(content, decision_probability=float("nan"))
    with pytest.raises(ValueError, match="shadow-only"):
        replace(content, shadow_only=False)


def test_append_is_idempotent_and_queryable_point_in_time(tmp_path):
    path = tmp_path / "ledger.sqlite3"
    with ShadowDecisionLedgerStoreV1(path) as store:
        first = store.append(_content(1), created_at_utc=T0)
        assert store.append(_content(1), created_at_utc="2026-10-14T12:00:01Z") == first
        later = store.append(
            _content(2, analytical="WATCH", risk="DEFER",
                     evaluated_at="2026-10-14T13:00:00Z", parents=(first.ledger_entry_id,)),
            created_at_utc="2026-10-14T13:00:00Z",
        )
        assert store.entries_total == 2
        assert store.get_by_entry_id(first.ledger_entry_id) == first
        assert store.list_by_token(chain="solana", network="mainnet", token_address=TOKEN) == (first, later)
        assert store.list_by_evaluation_id("evaluation-2") == (later,)
        assert store.list_by_decision("WATCH") == (later,)
        assert store.list_by_risk_decision("ALLOW") == (first,)
        assert store.latest_for_token_at_or_before(
            chain="solana", network="mainnet", token_address=TOKEN,
            evaluated_at_utc="2026-10-14T12:30:00Z",
        ) == first
        assert store.verify().status is ShadowDecisionLedgerVerificationStatusV1.VALID


def test_conflicting_duplicate_and_missing_parent_fail_closed(tmp_path):
    path = tmp_path / "ledger.sqlite3"
    with ShadowDecisionLedgerStoreV1(path) as store:
        original = _content()
        store.append(original, created_at_utc=T0)
        conflicting = replace(original, source_versions={"source:market": "v2"})
        with pytest.raises(ShadowDecisionLedgerContradictionV1) as failure:
            store.append(conflicting, created_at_utc=T0)
        assert failure.value.code is (
            ShadowDecisionLedgerContradictionCodeV1.LOGICAL_IDENTITY_PAYLOAD_MISMATCH
        )
        with pytest.raises(ShadowDecisionLedgerContradictionV1):
            store.append(
                replace(original, fusion_input_digest=_sha("conflicting-fusion")),
                created_at_utc=T0,
            )
        with pytest.raises(ShadowDecisionLedgerContradictionV1) as missing:
            store.append(_content(2, parents=(_sha("missing-parent"),)), created_at_utc=T0)
        assert missing.value.code is ShadowDecisionLedgerContradictionCodeV1.CAUSAL_PARENT_MISSING
        assert store.entries_total == 1
        assert store.metrics()["contradictions"] == 3


def test_sqlite_triggers_reject_update_and_delete(tmp_path):
    path = tmp_path / "ledger.sqlite3"
    with ShadowDecisionLedgerStoreV1(path) as store:
        store.append(_content(), created_at_utc=T0)
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            store._connection.execute(
                "UPDATE shadow_decision_ledger_v1 SET analytical_decision='WATCH'"
            )
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            store._connection.execute("DELETE FROM shadow_decision_ledger_v1")


@pytest.mark.parametrize("failpoint", [
    "BEFORE_INSERT", "AFTER_INSERT_BEFORE_HEAD", "AFTER_HEAD_BEFORE_COMMIT",
])
def test_crash_failpoints_never_expose_partial_chain(tmp_path, failpoint):
    path = tmp_path / f"{failpoint}.sqlite3"
    with ShadowDecisionLedgerStoreV1(path) as store:
        with pytest.raises(ShadowDecisionLedgerCrashInjectionV1):
            store.append(_content(), created_at_utc=T0, _failpoint=failpoint)
        assert store.entries_total == 0
        assert store.verify().status is ShadowDecisionLedgerVerificationStatusV1.VALID
        assert store.append(_content(), created_at_utc=T0).sequence == 1


def test_restart_recovers_head_chain_queries_and_idempotency(tmp_path):
    path = tmp_path / "ledger.sqlite3"
    with ShadowDecisionLedgerStoreV1(path) as store:
        first = store.append(_content(1), created_at_utc=T0)
        second = store.append(_content(2, parents=(first.ledger_entry_id,)), created_at_utc=T0)
    with ShadowDecisionLedgerStoreV1(path) as reopened:
        assert reopened.verify().status is ShadowDecisionLedgerVerificationStatusV1.VALID
        assert reopened.get_by_entry_id(second.ledger_entry_id) == second
        assert reopened.append(_content(1), created_at_utc=T0) == first
        third = reopened.append(_content(3, parents=(second.ledger_entry_id,)), created_at_utc=T0)
        assert third.sequence == 3


def test_two_writers_serialize_same_logical_entry(tmp_path):
    path = tmp_path / "ledger.sqlite3"
    ShadowDecisionLedgerStoreV1(path).close()
    barrier = threading.Barrier(2)
    results = []
    errors = []

    def write():
        try:
            with ShadowDecisionLedgerStoreV1(path) as store:
                barrier.wait()
                results.append(store.append(_content(), created_at_utc=T0))
        except BaseException as exc:  # pragma: no cover - asserted below
            errors.append(exc)

    threads = [threading.Thread(target=write) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert not errors
    assert len(results) == 2 and results[0] == results[1]
    with ShadowDecisionLedgerReaderV1(path) as reader:
        assert reader.entries_total == 1
        assert reader.verify().status is ShadowDecisionLedgerVerificationStatusV1.VALID


@pytest.mark.parametrize(
    "tamper", ["payload", "hash", "delete", "reorder", "head", "spurious"],
)
def test_verifier_detects_tampering(tmp_path, tamper):
    path = tmp_path / f"{tamper}.sqlite3"
    with ShadowDecisionLedgerStoreV1(path) as store:
        store.append(_content(1), created_at_utc=T0)
        store.append(_content(2), created_at_utc=T0)
        store.append(_content(3), created_at_utc=T0)
    connection = sqlite3.connect(path)
    connection.executescript("DROP TRIGGER sdl_no_update; DROP TRIGGER sdl_no_delete;")
    if tamper == "payload":
        connection.execute(
            "UPDATE shadow_decision_ledger_v1 SET content_json=? WHERE sequence=2",
            ("{}",),
        )
    elif tamper == "hash":
        connection.execute("UPDATE shadow_decision_ledger_v1 SET entry_hash=? WHERE sequence=2", (_sha("tampered"),))
    elif tamper == "delete":
        connection.execute("DELETE FROM shadow_decision_ledger_v1 WHERE sequence=2")
    elif tamper == "reorder":
        connection.execute("UPDATE shadow_decision_ledger_v1 SET sequence=-1 WHERE sequence=1")
        connection.execute("UPDATE shadow_decision_ledger_v1 SET sequence=1 WHERE sequence=2")
        connection.execute("UPDATE shadow_decision_ledger_v1 SET sequence=2 WHERE sequence=-1")
    elif tamper == "head":
        connection.execute("UPDATE shadow_decision_ledger_head_v1 SET head_entry_hash=?", (_sha("bad-head"),))
    else:
        previous = connection.execute(
            "SELECT entry_hash FROM shadow_decision_ledger_v1 WHERE sequence=3"
        ).fetchone()[0]
        content = _content(4)
        entry = ShadowDecisionLedgerEntryV1.seal(
            content, sequence=4, created_at_utc=T0, previous_entry_hash=previous,
        )
        connection.execute(
            """INSERT INTO shadow_decision_ledger_v1(
                   sequence,ledger_entry_id,chain,network,token_address,evaluation_id,
                   evaluated_at_utc,analytical_decision,risk_decision,content_json,
                   created_at_utc,previous_entry_hash,entry_hash,schema_version,shadow_only
               ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,1)""",
            (
                entry.sequence, content.ledger_entry_id, content.chain, content.network,
                content.token_address, content.evaluation_id, content.evaluated_at_utc,
                content.analytical_decision, content.risk_decision,
                json.dumps(content.to_dict(), sort_keys=True, separators=(",", ":")),
                entry.created_at_utc, entry.previous_entry_hash, entry.entry_hash,
                content.schema_version,
            ),
        )
    connection.commit()
    connection.close()
    assert verify_shadow_decision_ledger_v1(path).status is ShadowDecisionLedgerVerificationStatusV1.INVALID
    with pytest.raises(ShadowDecisionLedgerCorruptionV1):
        ShadowDecisionLedgerStoreV1(path)


def test_metrics_are_structured_and_latency_is_outside_hashes(tmp_path):
    with ShadowDecisionLedgerStoreV1(tmp_path / "ledger.sqlite3") as store:
        store.append(_content(1), created_at_utc=T0)
        store.append(_content(2, analytical="WATCH", risk="DEFER"), created_at_utc=T0)
        store.append(_content(3, analytical="REJECT", risk="BLOCK"), created_at_utc=T0)
        metrics = store.metrics()
    assert metrics["entries_total"] == 3
    assert (metrics["enters"], metrics["watches"], metrics["rejects"]) == (1, 1, 1)
    assert (metrics["allows"], metrics["defers"], metrics["blocks"]) == (1, 1, 1)
    assert metrics["append_ms"] >= 0 and metrics["chain_verify_ms"] >= 0


def test_entries_page_after_is_ordered_bounded_and_matches_entries(tmp_path):
    path = tmp_path / "ledger.sqlite3"
    with ShadowDecisionLedgerStoreV1(path) as ledger:
        appended = tuple(
            ledger.append(_content(index), created_at_utc=T0) for index in range(1, 8)
        )
        everything = ledger.entries()
        assert everything == appended
        assert ledger.entries_page_after(0, 3) == everything[:3]
        assert tuple(e.sequence for e in ledger.entries_page_after(0, 3)) == (1, 2, 3)
        assert ledger.entries_page_after(3, 2) == everything[3:5]
        assert ledger.entries_page_after(0, 100) == everything
        assert ledger.entries_page_after(5, 100) == everything[5:]
        assert ledger.entries_page_after(7, 5) == ()
        assert ledger.entries_page_after(50, 5) == ()
        assert ledger.entries_page_after(2, 0) == ()
        # Existing unbounded behaviour is unchanged.
        assert ledger.entries_after(5) == everything[5:]
        for bad in (-1, True, 1.5):
            with pytest.raises(ValueError):
                ledger.entries_page_after(0, bad)
        with pytest.raises(ValueError):
            ledger.entries_page_after("0", 1)
    with ShadowDecisionLedgerReaderV1(path) as reader:
        assert reader.entries_page_after(4, 2) == everything[4:6]


def test_entries_page_after_uses_the_primary_key_not_a_full_scan(tmp_path):
    path = tmp_path / "ledger.sqlite3"
    with ShadowDecisionLedgerStoreV1(path) as ledger:
        ledger.append(_content(1), created_at_utc=T0)
        plan = ledger._connection.execute(
            "EXPLAIN QUERY PLAN SELECT * FROM shadow_decision_ledger_v1 "
            "WHERE sequence>? ORDER BY sequence LIMIT ?", (0, 1),
        ).fetchall()
    detail = " ".join(str(row[-1]) for row in plan)
    assert "SEARCH" in detail and "PRIMARY KEY" in detail
    assert "TEMP B-TREE" not in detail
