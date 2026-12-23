from __future__ import annotations

import sqlite3

import pytest

from m3m3.decision.shadow_decision_ledger_contract_v1 import ShadowDecisionLedgerVerificationStatusV1
from m3m3.storage.shadow_decision_ledger_v1 import ShadowDecisionLedgerStoreV1
from m3m3.storage.signal_source_history_v1 import SignalSourceHistoryStoreV1

from test_shadow_decision_runtime_v1 import T3, TOKEN_A, _populate, _runtime, _trigger


def _committed_runtime(tmp_path, count=3):
    history = SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3")
    _populate(history, TOKEN_A)
    root = tmp_path / "runtime"
    with _runtime(root, history) as runtime:
        for index in range(count):
            runtime.admit(_trigger(order=index + 1, identity=f"incremental-{index}"))
        for _ in range(3):
            runtime.process_cycle(now_utc=T3)
        assert runtime.ledger.entries_total == count
        ledger_path = runtime.paths.ledger_db
    return history, root, ledger_path


def test_reopen_verifies_and_reconciles_only_new_entries(tmp_path, monkeypatch):
    history, root, ledger_path = _committed_runtime(tmp_path)
    full_passes, scanned_from, reconciled_from = [], [], []
    real_verify = ShadowDecisionLedgerStoreV1.verify
    real_from = ShadowDecisionLedgerStoreV1._verify_from
    real_after = ShadowDecisionLedgerStoreV1.entries_after

    def track_verify(self, *, check_budget=None):
        full_passes.append(1)
        return real_verify(self, check_budget=check_budget)

    def track_verify_from(self, after, *rest, check_budget=None):
        scanned_from.append(after)
        return real_from(self, after, *rest, check_budget=check_budget)

    monkeypatch.setattr(ShadowDecisionLedgerStoreV1, "verify", track_verify)
    monkeypatch.setattr(ShadowDecisionLedgerStoreV1, "_verify_from", track_verify_from)
    monkeypatch.setattr(ShadowDecisionLedgerStoreV1, "entries_after", lambda self, sequence: reconciled_from.append(sequence) or real_after(self, sequence))
    try:
        with _runtime(root, history) as runtime:
            assert runtime.ledger.entries_total == 3
            runtime.admit(_trigger(order=9, identity="incremental-new"))
            runtime.process_cycle(now_utc=T3)
            assert runtime.ledger.entries_total == 4
        assert full_passes == []
        assert scanned_from and min(scanned_from) == 3
        assert reconciled_from == [3]
    finally:
        history.close()


def test_rewritten_anchor_fails_closed(tmp_path):
    history, _root, ledger_path = _committed_runtime(tmp_path)
    history.close()
    connection = sqlite3.connect(ledger_path)
    connection.execute("DROP TRIGGER sdl_no_update")
    connection.execute("UPDATE shadow_decision_ledger_v1 SET entry_hash='f'||substr(entry_hash,2) WHERE sequence=3")
    connection.commit(); connection.close()
    store = ShadowDecisionLedgerStoreV1(ledger_path, verify_on_open=False)
    try:
        result = store.verify_appended()
        assert result.status is ShadowDecisionLedgerVerificationStatusV1.INVALID
        assert store._verified_anchor is None
    finally:
        store.close()


def test_verifying_an_unchanged_ledger_does_not_write(tmp_path):
    history, _root, ledger_path = _committed_runtime(tmp_path)
    history.close()
    store = ShadowDecisionLedgerStoreV1(ledger_path, verify_on_open=False)
    try:
        assert store.verify_appended().status is ShadowDecisionLedgerVerificationStatusV1.VALID
        before = store._connection.total_changes
        assert store.verify_appended().status is ShadowDecisionLedgerVerificationStatusV1.VALID
        assert store._connection.total_changes == before
    finally:
        store.close()


def test_runtime_skips_known_triggers_on_ingest(tmp_path, monkeypatch):
    history, root, _ledger = _committed_runtime(tmp_path)
    admitted = []
    try:
        with _runtime(root, history) as runtime:
            known = [_trigger(order=index + 1, identity=f"incremental-{index}") for index in range(3)]
            fresh = _trigger(order=7, identity="incremental-fresh")
            runtime.trigger_source = lambda: (*known, fresh)
            real = runtime.admit
            monkeypatch.setattr(runtime, "admit", lambda trigger: admitted.append(trigger.trigger_id) or real(trigger))
            runtime.process_cycle(now_utc=T3)
        assert admitted == [fresh.trigger_id]
    finally:
        history.close()


# --- E2 item 2: capture verifies from the persisted anchor (read-only reader) ---
from m3m3.decision.shadow_decision_ledger_contract_v1 import ShadowDecisionLedgerVerificationCodeV1
from m3m3.storage.shadow_decision_ledger_v1 import ShadowDecisionLedgerReaderV1


def _set_anchor(ledger_path, sequence):
    connection = sqlite3.connect(ledger_path)
    row = connection.execute(
        "SELECT ledger_entry_id,entry_hash FROM shadow_decision_ledger_v1 WHERE sequence=?",
        (sequence,)).fetchone()
    connection.execute("DELETE FROM shadow_decision_ledger_verified_v1")
    connection.execute(
        "INSERT INTO shadow_decision_ledger_verified_v1 VALUES(1,?,?,?,'2026-01-01T00:00:00Z')",
        (sequence, row[0], row[1]))
    connection.commit(); connection.close()


def _tamper(ledger_path, sql, *params):
    connection = sqlite3.connect(ledger_path)
    connection.execute("DROP TRIGGER IF EXISTS sdl_no_update")
    connection.execute(sql, params)
    connection.commit(); connection.close()


def _reader_from_anchor(ledger_path, calls):
    reader = ShadowDecisionLedgerReaderV1(ledger_path)
    real = reader._verify_from

    def track_verify_from(after, *rest, check_budget=None):
        calls.append(after)
        return real(after, *rest, check_budget=check_budget)

    reader._verify_from = track_verify_from
    return reader


def test_anchor_verify_equals_full_verify_on_a_valid_ledger(tmp_path):
    history, _root, ledger_path = _committed_runtime(tmp_path)
    history.close()
    for anchor_sequence in (1, 2, 3):
        _set_anchor(ledger_path, anchor_sequence)
        calls = []
        with _reader_from_anchor(ledger_path, calls=calls) as reader:
            fast = reader.verify_from_persisted_anchor()
            assert calls == [anchor_sequence]
            full = reader.verify()
        assert (fast.status, fast.codes, fast.entries_verified, fast.head_sequence, fast.head_entry_hash) == (
            full.status, full.codes, full.entries_verified, full.head_sequence, full.head_entry_hash)
        assert fast.status is ShadowDecisionLedgerVerificationStatusV1.VALID


def test_anchor_verify_detects_a_tampered_row_after_the_anchor(tmp_path):
    history, _root, ledger_path = _committed_runtime(tmp_path)
    history.close()
    _set_anchor(ledger_path, 2)
    _tamper(ledger_path, "UPDATE shadow_decision_ledger_v1 SET content_json=replace(content_json,'a','b') WHERE sequence=3")
    with ShadowDecisionLedgerReaderV1(ledger_path) as reader:
        assert reader.verify_from_persisted_anchor().status is ShadowDecisionLedgerVerificationStatusV1.INVALID


@pytest.mark.parametrize("mode", ["hash", "missing"])
def test_anchor_verify_rejects_a_tampered_or_missing_anchor_row(tmp_path, mode):
    history, _root, ledger_path = _committed_runtime(tmp_path)
    history.close()
    _set_anchor(ledger_path, 2)
    if mode == "hash":
        _tamper(ledger_path, "UPDATE shadow_decision_ledger_v1 SET entry_hash='f'||substr(entry_hash,2) WHERE sequence=2")
    else:
        connection = sqlite3.connect(ledger_path)
        connection.execute("UPDATE shadow_decision_ledger_verified_v1 SET head_sequence=99")
        connection.commit(); connection.close()
    with ShadowDecisionLedgerReaderV1(ledger_path) as reader:
        result = reader.verify_from_persisted_anchor()
    assert result.status is ShadowDecisionLedgerVerificationStatusV1.INVALID
    assert ShadowDecisionLedgerVerificationCodeV1.PREVIOUS_HASH_MISMATCH in result.codes


@pytest.mark.parametrize("drop_table", [False, True])
def test_no_anchor_falls_back_to_the_full_verify(tmp_path, drop_table):
    history, _root, ledger_path = _committed_runtime(tmp_path)
    history.close()
    connection = sqlite3.connect(ledger_path)
    if drop_table:
        connection.execute("DROP TABLE shadow_decision_ledger_verified_v1")
    else:
        connection.execute("DELETE FROM shadow_decision_ledger_verified_v1")
    connection.commit(); connection.close()
    calls = []
    with _reader_from_anchor(ledger_path, calls=calls) as reader:
        assert reader.verify_from_persisted_anchor().status is ShadowDecisionLedgerVerificationStatusV1.VALID
    assert calls == [0], "no anchor means a full pass from genesis"


def test_row_before_the_anchor_is_not_seen_at_start_but_full_verify_detects_it(tmp_path):
    """Accepted limitation, documented: covered by full verify at close."""
    history, _root, ledger_path = _committed_runtime(tmp_path)
    history.close()
    _set_anchor(ledger_path, 3)
    _tamper(ledger_path, "UPDATE shadow_decision_ledger_v1 SET content_json=replace(content_json,'a','b') WHERE sequence=1")
    with ShadowDecisionLedgerReaderV1(ledger_path) as reader:
        assert reader.verify_from_persisted_anchor().status is ShadowDecisionLedgerVerificationStatusV1.VALID
        assert reader.verify().status is ShadowDecisionLedgerVerificationStatusV1.INVALID


def test_anchor_verify_never_writes(tmp_path):
    history, _root, ledger_path = _committed_runtime(tmp_path)
    history.close()
    _set_anchor(ledger_path, 2)
    before = ledger_path.read_bytes()
    with ShadowDecisionLedgerReaderV1(ledger_path) as reader:
        reader.verify_from_persisted_anchor()
        assert reader._connection.total_changes == 0
    assert ledger_path.read_bytes() == before
