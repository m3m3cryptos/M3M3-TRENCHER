from __future__ import annotations

import hashlib
import random
import sqlite3

from m3m3.decision.shadow_decision_runtime_contract_v1 import (
    ShadowDecisionTriggerKindV1, ShadowDecisionTriggerV1,
)
from m3m3.storage.decision_intake_bridge_state_v1 import DecisionIntakeBridgeStateStoreV1

SOURCES = ("CANONICAL_EVENTS", "FUSED_SNAPSHOTS", "WALLET_TRADES", "LINEAGE")
FIELDS = ("alpha", "beta", "daily_realized_pnl", "zeta", "équité")
KINDS = tuple(kind.value for kind in ShadowDecisionTriggerKindV1)


def _store(path):
    return DecisionIntakeBridgeStateStoreV1(path, policy_digest="p", risk_seed_digest="r")


def _assert_matches_scan(store):
    scan = store._scan_stats()
    assert store.stats() == scan
    assert list(store.stats()) == list(scan)
    assert list(store.stats()["processed_by_source"]) == list(scan["processed_by_source"])
    assert list(store.stats()["triggers_by_type"]) == list(scan["triggers_by_type"])
    assert all(type(v) is int for v in store.stats()["processed_by_source"].values())
    assert store.missing_field_frequency() == store._scan_missing_field_frequency()
    assert list(store.missing_field_frequency()) == list(store._scan_missing_field_frequency())
    assert store.watermarks() == store._scan_stats()["watermarks"]


def _record(store, rng, serial, *, reuse=None):
    source = rng.choice(SOURCES)
    row_id = f"row-{rng.randint(0, 40)}"  # collisions exercise the idempotent replay path
    kind = rng.choice(KINDS)
    triggers = [
        ShadowDecisionTriggerV1.create(
            chain="solana", network="mainnet", token_address=f"Tok{rng.randint(0, 9):040d}",
            trigger_kind=kind, trigger_identity=f"{source}:{row_id}:{k}",
            evaluated_at_utc=f"2026-10-16T00:{rng.randint(0, 59):02d}:00Z",
            durable_order=serial * 10 + k, source_digest=hashlib.sha256(f"{source}{row_id}{k}".encode()).hexdigest(),
        )
        for k in range(rng.randint(0, 3))
    ]
    risks = []
    for trigger in triggers:
        missing = sorted(rng.sample(FIELDS, rng.randint(0, len(FIELDS))))
        risks.append({
            "context_id": hashlib.sha256(trigger.trigger_id.encode()).hexdigest(),
            "trigger_id": trigger.trigger_id, "chain": "solana", "network": "mainnet",
            "token_address": trigger.token_address, "available_at_utc": "2026-10-16T00:00:00Z",
            "complete": not missing, "missing_fields": missing,
            "payload": None if missing else {"x": 1},
        })
    digest = hashlib.sha256(f"{source}{row_id}".encode()).hexdigest()
    try:
        store.record_source(
            source_name=source, source_row_id=row_id, source_digest=digest,
            source_event_at_utc="2026-10-16T00:00:00Z", available_at_utc="2026-10-16T00:00:01Z",
            metadata={}, triggers=triggers, risk_records=risks,
        )
    except Exception:  # a contradicting replay is rejected and rolled back; counters must not drift
        pass


def test_counters_match_full_scans_after_random_public_writes(tmp_path):
    rng = random.Random(1113)
    with _store(tmp_path / "state.sqlite3") as store:
        _assert_matches_scan(store)
        for serial in range(120):
            _record(store, rng, serial)
            if serial % 7 == 0:
                _assert_matches_scan(store)
            if serial % 31 == 0:
                store.mark_bootstrap_complete(rng.choice(SOURCES))
        _assert_matches_scan(store)
        assert store.stats()["trigger_count"] > 0 and store.missing_field_frequency()


def test_counters_follow_raw_updates_and_deletes_of_risk_rows(tmp_path):
    rng = random.Random(7)
    with _store(tmp_path / "state.sqlite3") as store:
        for serial in range(40):
            _record(store, rng, serial)
        connection = store._connection
        connection.execute(
            """UPDATE decision_intake_risk_context_v1
               SET complete=1-complete,missing_fields_json='["alpha","alpha","omega"]'
               WHERE rowid%3=0""")
        _assert_matches_scan(store)
        connection.execute("DELETE FROM decision_intake_risk_context_v1 WHERE rowid%2=0")
        _assert_matches_scan(store)
        connection.execute("DELETE FROM decision_intake_source_trigger_v1")
        connection.execute("DELETE FROM decision_intake_publication_closed_trigger_v1")
        connection.execute("DELETE FROM decision_intake_risk_context_v1")
        connection.execute("DELETE FROM decision_intake_trigger_v1 WHERE rowid%2=0")
        connection.execute("DELETE FROM decision_intake_processed_source_v1 WHERE rowid%2=0")
        _assert_matches_scan(store)


def test_insert_or_ignore_counts_only_rows_really_inserted(tmp_path):
    with _store(tmp_path / "state.sqlite3") as store:
        for _ in range(3):
            store._connection.execute(
                """INSERT OR IGNORE INTO decision_intake_processed_source_v1
                   VALUES('S','r1','d','2026-10-16T00:00:00.000000Z','2026-10-16T00:00:00.000000Z','{}')""")
        assert store.stats()["processed_rows"] == 1
        _assert_matches_scan(store)


def _populate(path, count=60):
    rng = random.Random(99)
    with _store(path) as store:
        for serial in range(count):
            _record(store, rng, serial)
        return store.stats(), store.missing_field_frequency()


def test_initialisation_on_a_database_created_without_the_counter_table(tmp_path):
    path = tmp_path / "state.sqlite3"
    expected = _populate(path)
    raw = sqlite3.connect(path)
    for name in ("processed", "trigger", "risk"):
        for suffix in ("ai", "ad", "au"):
            raw.execute(f"DROP TRIGGER dib_counter_{name}_{suffix}")
    raw.execute("DROP TABLE decision_intake_counter_v1")
    raw.commit()
    raw.close()
    with _store(path) as store:
        assert (store.stats(), store.missing_field_frequency()) == expected
        _assert_matches_scan(store)
        marker = store._connection.execute(
            "SELECT value FROM decision_intake_counter_v1 WHERE name='_initialised'").fetchone()
        assert marker[0] == 1
        rng = random.Random(5)
        for serial in range(100, 130):  # counters keep following writes after init
            _record(store, rng, serial)
        _assert_matches_scan(store)


def test_initialisation_runs_once_and_repairs_a_contradicting_counter(tmp_path):
    path = tmp_path / "state.sqlite3"
    expected = _populate(path)
    with _store(path) as store:
        traced = []
        store._connection.set_trace_callback(traced.append)
        store._ensure_counters()
        assert not any("json_each" in sql or "DELETE FROM decision_intake_counter_v1" in sql for sql in traced)
        store._connection.set_trace_callback(None)
        store._connection.execute("UPDATE decision_intake_counter_v1 SET value=value+5 WHERE name='trigger_count'")
    with _store(path) as store:  # reopen: totals contradict the counter, so it is rebuilt
        assert (store.stats(), store.missing_field_frequency()) == expected
    raw = sqlite3.connect(path)  # empty counter table but data present
    raw.execute("DELETE FROM decision_intake_counter_v1")
    raw.commit()
    raw.close()
    with _store(path) as store:
        assert (store.stats(), store.missing_field_frequency()) == expected


def test_stats_and_missing_field_frequency_do_not_scan_the_data_tables(tmp_path):
    with _store(tmp_path / "state.sqlite3") as store:
        rng = random.Random(3)
        for serial in range(30):
            _record(store, rng, serial)
        traced = []
        store._connection.set_trace_callback(traced.append)
        store.stats()
        store.missing_field_frequency()
        store._connection.set_trace_callback(None)
        assert traced
        text = " ".join(traced)
        for table in ("processed_source_v1", "trigger_v1", "risk_context_v1", "json_each", "json_extract"):
            assert table not in text
